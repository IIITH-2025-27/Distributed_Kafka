package client

import (
	"context"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// ConsumerConfig configures a Consumer.
type ConsumerConfig struct {
	Brokers           string
	GroupID           string
	Topics            []string
	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration
	MaxUnacked        int           // max delivered-but-uncommitted records per partition (FR-21)
	QueueSize         int           // bounded fetcher -> processor channel (FR-22)
	CommitInterval    time.Duration // commit at least this often
	CommitEvery       int           // and after this many processed records
	FetchMaxBytes     int32
	Assignor          string // range | roundrobin | sticky
	AutoOffsetReset   string // earliest | latest
	CrashAfterProcess int    // fault injection: exit after the Nth record is processed, before it is committed (FR-27)
	Events            *metrics.EventLog
	Logger            *slog.Logger
	Metrics           *metrics.Registry
}

func (c *ConsumerConfig) defaults() {
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = 3 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 500 * time.Millisecond
	}
	if c.MaxUnacked <= 0 {
		c.MaxUnacked = 100
	}
	if c.QueueSize <= 0 {
		c.QueueSize = 500
	}
	if c.CommitInterval <= 0 {
		c.CommitInterval = 200 * time.Millisecond
	}
	if c.CommitEvery <= 0 {
		c.CommitEvery = 50
	}
	if c.FetchMaxBytes <= 0 {
		c.FetchMaxBytes = 256 << 10
	}
	if c.Assignor == "" {
		c.Assignor = "sticky"
	}
	if c.AutoOffsetReset == "" {
		c.AutoOffsetReset = "earliest"
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = metrics.Default
	}
}

// Message is a record delivered to the handler.
type Message struct {
	Topic      string
	Partition  int32
	Offset     int64
	Key        []byte
	Value      []byte
	Timestamp  int64
	MemberID   string
	Generation int32
}

// Handler processes one message. Returning an error stops the session and the
// message is redelivered after the rebalance.
type Handler func(ctx context.Context, m Message) error

// Consumer is a member of a consumer group. Its loop is
// fetch -> bounded queue -> process -> commit, so delivery is at-least-once:
// an offset is committed only after its record has been processed (FR-25).
type Consumer struct {
	cfg       ConsumerConfig
	cluster   *Cluster
	log       *slog.Logger
	memberID  string
	processed atomic.Int64
}

// NewConsumer creates a consumer.
func NewConsumer(cfg ConsumerConfig) *Consumer {
	cfg.defaults()
	return &Consumer{cfg: cfg, cluster: NewCluster(cfg.Brokers), log: cfg.Logger}
}

// MemberID returns the coordinator-assigned member ID.
func (c *Consumer) MemberID() string { return c.memberID }

// Processed returns how many records this consumer has processed.
func (c *Consumer) Processed() int64 { return c.processed.Load() }

// Run joins the group and consumes until ctx is cancelled, then leaves the
// group gracefully.
func (c *Consumer) Run(ctx context.Context, h Handler) error {
	defer c.cluster.Close()
	for {
		if ctx.Err() != nil {
			c.leave()
			return nil
		}
		resp, err := c.join(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.leave()
				return nil
			}
			sleepCtx(ctx, 200*time.Millisecond)
			continue
		}
		s := newSession(c, resp)
		reason := s.run(ctx, h)
		c.log.Info("session ended", "generation", resp.Generation, "reason", reason)
		if reason == "unknown_member" {
			// The coordinator expired us; join again as a new member.
			c.memberID = ""
		}
	}
}

func (c *Consumer) join(ctx context.Context) (*pb.JoinGroupResponse, error) {
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		cli, _, err := c.cluster.Coordinator(ctx)
		if err != nil {
			c.cluster.Refresh(ctx)
			sleepCtx(ctx, 200*time.Millisecond)
			continue
		}
		jctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		resp, err := cli.JoinGroup(jctx, &pb.JoinGroupRequest{
			GroupId: c.cfg.GroupID, MemberId: c.memberID, Topics: c.cfg.Topics,
			SessionTimeoutMs: c.cfg.SessionTimeout.Milliseconds(), Assignor: c.cfg.Assignor,
		})
		cancel()
		if err != nil {
			c.cluster.Refresh(ctx)
			sleepCtx(ctx, 200*time.Millisecond)
			continue
		}
		switch resp.Code {
		case pb.ErrorCode_OK:
			c.memberID = resp.MemberId
			return resp, nil
		case pb.ErrorCode_REBALANCE_IN_PROGRESS:
			c.memberID = resp.MemberId
		case pb.ErrorCode_UNKNOWN_MEMBER:
			c.memberID = ""
		case pb.ErrorCode_ERR_NOT_COORDINATOR:
			c.cluster.Refresh(ctx)
			sleepCtx(ctx, 200*time.Millisecond)
		default:
			c.log.Warn("join failed", "code", resp.Code.String(), "message", resp.Message)
			sleepCtx(ctx, 500*time.Millisecond)
		}
	}
}

func (c *Consumer) leave() {
	if c.memberID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cli, _, err := c.cluster.Coordinator(ctx)
	if err != nil {
		return
	}
	resp, err := cli.LeaveGroup(ctx, &pb.LeaveGroupRequest{GroupId: c.cfg.GroupID, MemberId: c.memberID})
	if err == nil && resp.Code == pb.ErrorCode_OK {
		c.cfg.Events.Emit("left", map[string]interface{}{"member": c.memberID})
		c.log.Info("left group", "member", c.memberID)
	}
	c.memberID = ""
}

// ---------------------------------------------------------------- session

// partState tracks one owned partition during a session.
type partState struct {
	topic     string
	partition int32
	ownerGen  int64
	sem       chan struct{} // one token per delivered, uncommitted record

	mu        sync.Mutex
	processed int64 // next offset after the last processed record
	committed int64 // last committed offset
	hw        atomic.Int64
	fenced    atomic.Bool
}

type delivery struct {
	part *partState
	msg  Message
}

// session is one generation of group membership.
type session struct {
	c        *Consumer
	gen      int32
	parts    []*partState
	queue    chan delivery
	rejoin   chan string
	commitCh chan struct{}
}

func newSession(c *Consumer, resp *pb.JoinGroupResponse) *session {
	s := &session{
		c: c, gen: resp.Generation, queue: make(chan delivery, c.cfg.QueueSize),
		rejoin: make(chan string, 1), commitCh: make(chan struct{}, 1),
	}
	for _, a := range resp.Assignments {
		s.parts = append(s.parts, &partState{
			topic: a.Topic, partition: a.Partition, ownerGen: a.OwnerGen,
			sem: make(chan struct{}, c.cfg.MaxUnacked), processed: -1, committed: -1,
		})
	}
	sort.Slice(s.parts, func(i, j int) bool {
		if s.parts[i].topic != s.parts[j].topic {
			return s.parts[i].topic < s.parts[j].topic
		}
		return s.parts[i].partition < s.parts[j].partition
	})
	return s
}

func (s *session) requestRejoin(reason string) {
	select {
	case s.rejoin <- reason:
	default:
	}
}

func (s *session) assignmentFields() map[string]interface{} {
	var ps []string
	gens := map[string]int64{}
	for _, p := range s.parts {
		k := p.topic + "/" + strconv.Itoa(int(p.partition))
		ps = append(ps, k)
		gens[k] = p.ownerGen
	}
	return map[string]interface{}{"member": s.c.memberID, "generation": s.gen, "partitions": ps, "owner_gens": gens}
}

func (s *session) run(parent context.Context, h Handler) string {
	c := s.c
	c.cfg.Events.Emit("assigned", s.assignmentFields())
	c.log.Info("assignment received", "member", c.memberID, "generation", s.gen, "partitions", len(s.parts))

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var wg sync.WaitGroup
	for _, p := range s.parts {
		wg.Add(1)
		go func(p *partState) {
			defer wg.Done()
			s.fetchLoop(ctx, p)
		}(p)
	}
	procDone := make(chan struct{})
	go func() {
		defer close(procDone)
		s.processLoop(ctx, h)
	}()

	hb := time.NewTicker(c.cfg.HeartbeatInterval)
	defer hb.Stop()
	commit := time.NewTicker(c.cfg.CommitInterval)
	defer commit.Stop()
	lag := time.NewTicker(500 * time.Millisecond)
	defer lag.Stop()

	reason := ""
loop:
	for {
		select {
		case <-parent.Done():
			reason = "shutdown"
			break loop
		case r := <-s.rejoin:
			reason = r
			break loop
		case <-hb.C:
			if r := s.heartbeat(parent); r != "" {
				reason = r
				break loop
			}
		case <-commit.C:
			s.commitAll(parent)
		case <-s.commitCh:
			s.commitAll(parent)
		case <-lag.C:
			s.reportLag()
		}
	}
	// Eager revoke: stop fetching and processing, then commit what was
	// processed so the next owner starts from there.
	cancel()
	wg.Wait()
	<-procDone
	fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
	s.commitAll(fctx)
	fcancel()
	c.cfg.Events.Emit("revoked", map[string]interface{}{"member": c.memberID, "generation": s.gen, "reason": reason})
	return reason
}

func (s *session) startOffset(ctx context.Context, p *partState) (int64, bool) {
	c := s.c
	for ctx.Err() == nil {
		cli, _, err := c.cluster.Coordinator(ctx)
		if err == nil {
			fctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			var resp *pb.FetchOffsetResponse
			resp, err = cli.FetchOffset(fctx, &pb.FetchOffsetRequest{GroupId: c.cfg.GroupID, Topic: p.topic, Partition: p.partition})
			cancel()
			if err == nil && resp.Code == pb.ErrorCode_OK {
				if resp.Offset >= 0 {
					return resp.Offset, true
				}
				if c.cfg.AutoOffsetReset == "latest" {
					return -1, true // resolved by the first fetch
				}
				return 0, true
			}
		}
		c.cluster.Refresh(ctx)
		if !sleepCtx(ctx, 200*time.Millisecond) {
			break
		}
	}
	return 0, false
}

// fetchLoop reads one partition from its leader. Before handing each record
// to the processor it takes a token from the partition's semaphore, so at
// most MaxUnacked records are delivered but not yet committed (FR-21). The
// queue send blocks when the processor is behind (FR-22).
func (s *session) fetchLoop(ctx context.Context, p *partState) {
	c := s.c
	offset, ok := s.startOffset(ctx, p)
	if !ok {
		return
	}
	latest := offset < 0
	if latest {
		offset = 0
	}
	p.mu.Lock()
	p.processed, p.committed = offset, offset
	p.mu.Unlock()
	first := true
	for ctx.Err() == nil {
		addr, err := c.cluster.Leader(ctx, p.topic, p.partition)
		if err != nil {
			c.cluster.Refresh(ctx)
			sleepCtx(ctx, 200*time.Millisecond)
			continue
		}
		cli, err := c.cluster.Pool.Broker(addr)
		if err != nil {
			sleepCtx(ctx, 200*time.Millisecond)
			continue
		}
		fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := cli.Fetch(fctx, &pb.FetchRequest{Topic: p.topic, Partition: p.partition, Offset: offset,
			MaxBytes: c.cfg.FetchMaxBytes, MaxWaitMs: 500})
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.cluster.Refresh(ctx)
			sleepCtx(ctx, 100*time.Millisecond)
			continue
		}
		switch resp.Code {
		case pb.ErrorCode_OK:
		case pb.ErrorCode_OFFSET_OUT_OF_RANGE:
			next := resp.LogStartOffset
			if offset > resp.LogEndOffset {
				next = resp.HighWatermark
			}
			c.log.Warn("offset out of range, resetting", "partition", p.partition, "offset", offset, "to", next)
			offset = next
			p.mu.Lock()
			p.processed, p.committed = offset, offset
			p.mu.Unlock()
			continue
		case pb.ErrorCode_NOT_LEADER, pb.ErrorCode_UNKNOWN_TOPIC:
			c.cluster.Refresh(ctx)
			sleepCtx(ctx, 100*time.Millisecond)
			continue
		default:
			sleepCtx(ctx, 200*time.Millisecond)
			continue
		}
		if latest {
			latest = false
			offset = resp.HighWatermark
			p.mu.Lock()
			p.processed, p.committed = offset, offset
			p.mu.Unlock()
			continue
		}
		p.hw.Store(resp.HighWatermark)
		if first {
			first = false
			c.cfg.Events.Emit("fetching", map[string]interface{}{
				"member": c.memberID, "generation": s.gen, "topic": p.topic, "partition": p.partition, "offset": offset,
			})
		}
		for _, r := range resp.Records {
			select {
			case p.sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			if p.fenced.Load() {
				return
			}
			d := delivery{part: p, msg: Message{
				Topic: p.topic, Partition: p.partition, Offset: r.Offset, Key: r.Key, Value: r.Value,
				Timestamp: r.Timestamp, MemberID: c.memberID, Generation: s.gen,
			}}
			select {
			case s.queue <- d:
			case <-ctx.Done():
				return
			}
			offset = r.Offset + 1
		}
	}
}

// processLoop runs the handler for each delivery, then marks it processed.
// The offset is committed later, so a crash in between causes redelivery,
// never a skip.
func (s *session) processLoop(ctx context.Context, h Handler) {
	c := s.c
	sinceCommit := 0
	for {
		var d delivery
		select {
		case <-ctx.Done():
			return
		case d = <-s.queue:
		}
		if ctx.Err() != nil {
			return
		}
		if d.part.fenced.Load() {
			continue
		}
		if err := h(ctx, d.msg); err != nil {
			if ctx.Err() != nil {
				return
			}
			c.log.Error("handler failed", "partition", d.msg.Partition, "offset", d.msg.Offset, "err", err)
			s.requestRejoin("handler_error")
			return
		}
		d.part.mu.Lock()
		d.part.processed = d.msg.Offset + 1
		d.part.mu.Unlock()
		n := c.processed.Add(1)
		c.cfg.Metrics.Counter("consumer_records_processed").Inc()

		if c.cfg.CrashAfterProcess > 0 && n == int64(c.cfg.CrashAfterProcess) {
			c.cfg.Events.Emit("crash_injected", map[string]interface{}{
				"member": c.memberID, "generation": s.gen, "processed": n,
				"partition": d.msg.Partition, "offset": d.msg.Offset,
			})
			c.log.Error("CRASH INJECTED after processing, before commit", "processed", n,
				"partition", d.msg.Partition, "offset", d.msg.Offset)
			os.Exit(3)
		}

		sinceCommit++
		if sinceCommit >= c.cfg.CommitEvery {
			sinceCommit = 0
			select {
			case s.commitCh <- struct{}{}:
			default:
			}
		}
	}
}

// commitAll commits the processed offset of every owned partition.
func (s *session) commitAll(ctx context.Context) {
	c := s.c
	for _, p := range s.parts {
		if p.fenced.Load() {
			continue
		}
		p.mu.Lock()
		target, prev := p.processed, p.committed
		p.mu.Unlock()
		if target < 0 || target <= prev {
			continue
		}
		code, err := s.commit(ctx, p, target)
		if err != nil {
			c.cluster.Refresh(ctx)
			continue
		}
		switch code {
		case pb.ErrorCode_OK:
			p.mu.Lock()
			p.committed = target
			p.mu.Unlock()
			// Committed records no longer count against max.unacked.
		release:
			for i := int64(0); i < target-prev; i++ {
				select {
				case <-p.sem:
				default:
					break release
				}
			}
		case pb.ErrorCode_ERR_FENCED:
			p.fenced.Store(true)
			c.cfg.Metrics.Counter("consumer_commits_fenced").Inc()
			c.cfg.Events.Emit("commit_fenced", map[string]interface{}{
				"member": c.memberID, "generation": s.gen, "topic": p.topic, "partition": p.partition,
				"owner_gen": p.ownerGen, "offset": target,
			})
			c.log.Warn("commit REJECTED: ERR_FENCED, stopping partition and rejoining",
				"partition", p.partition, "owner_gen", p.ownerGen, "offset", target)
			s.requestRejoin("fenced")
		case pb.ErrorCode_ERR_NOT_COORDINATOR:
			c.cluster.Refresh(ctx)
		default:
			c.log.Warn("commit failed", "partition", p.partition, "code", code.String())
		}
	}
}

func (s *session) commit(ctx context.Context, p *partState, offset int64) (pb.ErrorCode, error) {
	c := s.c
	cli, _, err := c.cluster.Coordinator(ctx)
	if err != nil {
		return pb.ErrorCode_INTERNAL_ERROR, err
	}
	cctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	resp, err := cli.CommitOffset(cctx, &pb.CommitOffsetRequest{
		GroupId: c.cfg.GroupID, Topic: p.topic, Partition: p.partition, Offset: offset,
		MemberId: c.memberID, OwnerGen: p.ownerGen,
	})
	if err != nil {
		return pb.ErrorCode_INTERNAL_ERROR, err
	}
	if resp.Code == pb.ErrorCode_OK {
		c.cfg.Metrics.Counter("consumer_commits").Inc()
	}
	return resp.Code, nil
}

// heartbeat returns a non-empty reason when the session must end. Losing the
// coordinator is not a reason: the consumer finds the new one and keeps going
// (FR-39, FR-40).
func (s *session) heartbeat(ctx context.Context) string {
	c := s.c
	cli, _, err := c.cluster.Coordinator(ctx)
	if err != nil {
		c.cluster.Refresh(ctx)
		return ""
	}
	hctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	resp, err := cli.Heartbeat(hctx, &pb.HeartbeatRequest{GroupId: c.cfg.GroupID, MemberId: c.memberID, Generation: s.gen})
	cancel()
	if err != nil {
		c.cluster.Refresh(ctx)
		return ""
	}
	switch resp.Code {
	case pb.ErrorCode_OK:
		return ""
	case pb.ErrorCode_REBALANCE_IN_PROGRESS:
		return "rebalance"
	case pb.ErrorCode_ILLEGAL_GENERATION:
		return "illegal_generation"
	case pb.ErrorCode_UNKNOWN_MEMBER:
		c.cfg.Events.Emit("unknown_member", map[string]interface{}{"member": c.memberID, "generation": s.gen})
		return "unknown_member"
	case pb.ErrorCode_ERR_NOT_COORDINATOR:
		c.cluster.Refresh(ctx)
	}
	return ""
}

func (s *session) reportLag() {
	var total int64
	inflightMax := 0
	for _, p := range s.parts {
		p.mu.Lock()
		committed := p.committed
		p.mu.Unlock()
		if hw := p.hw.Load(); committed >= 0 && hw > committed {
			total += hw - committed
		}
		if n := len(p.sem); n > inflightMax {
			inflightMax = n
		}
	}
	s.c.cfg.Metrics.Gauge("consumer_lag").Set(total)
	s.c.cfg.Metrics.Gauge("consumer_unacked_max").Set(int64(inflightMax))
	s.c.cfg.Events.Emit("lag", map[string]interface{}{
		"member": s.c.memberID, "generation": s.gen, "lag": total,
		"unacked_max": inflightMax, "max_unacked_limit": s.c.cfg.MaxUnacked,
	})
}
