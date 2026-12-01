// Package replication implements one partition replica on a broker: the
// leader's bounded append queue, ISR tracking and high watermark, and the
// follower's fetch loop with divergent-log truncation (FR-6 .. FR-10, FR-23,
// FR-24).
package replication

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/storage"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// Role of this broker for a partition.
type Role int

const (
	RoleNone Role = iota
	RoleLeader
	RoleFollower
)

func (r Role) String() string {
	switch r {
	case RoleLeader:
		return "leader"
	case RoleFollower:
		return "follower"
	}
	return "none"
}

// Errors returned by Produce and Fetch.
var (
	ErrNotLeader         = errors.New("replication: not leader")
	ErrBackpressure      = errors.New("replication: append queue full")
	ErrNotEnoughReplicas = errors.New("replication: not enough in-sync replicas")
	ErrTimeout           = errors.New("replication: timed out waiting for ISR")
)

const hwCheckpointFile = "high-watermark"

// Config holds replication settings.
type Config struct {
	BrokerID          int32
	MinInsyncReplicas int
	ReplicaLagTimeMax time.Duration
	AppendQueueSize   int
	AppendDelay       time.Duration
	FetchMaxBytes     int32
	FetchMaxWait      time.Duration
}

// Deps are the callbacks a partition needs from its broker.
type Deps struct {
	BrokerAddr func(id int32) (string, bool)
	Client     func(addr string) (pb.BrokerClient, error)
	AlterISR   func(ctx context.Context, topic string, partition, leaderEpoch int32, isr []int32) error
	Logger     *slog.Logger
	Metrics    *metrics.Registry
}

type follower struct {
	leo          int64 // follower has every offset < leo; -1 = unknown
	lastCaughtUp time.Time
}

type appendReq struct {
	records    []storage.Record
	producerID int64
	baseSeq    int64
	done       chan appendResult
}

type appendResult struct {
	base, last int64
	duplicate  bool
	err        error
}

// producerState is what the leader remembers about an idempotent producer on
// this partition: its last appended sequence number and that record's offset.
type producerState struct {
	lastSeq    int64
	lastOffset int64
}

// Partition is one replica of a topic partition on this broker.
type Partition struct {
	Topic string
	ID    int32
	Log   *storage.Log

	cfg  Config
	deps Deps
	log  *slog.Logger

	mu          sync.Mutex
	role        Role
	leaderID    int32
	leaderEpoch int32
	replicas    []int32
	isr         []int32
	hw          int64 // records with offset < hw are committed
	hwCh        chan struct{}
	followers   map[int32]*follower
	isrPending  time.Time
	queue       chan *appendReq
	stop        context.CancelFunc
	savedHW     int64
	producers   map[int64]producerState // idempotent producer de-duplication state
}

// NewPartition opens the partition's log in dir.
func NewPartition(topic string, id int32, dir string, opts storage.Options, cfg Config, deps Deps) (*Partition, error) {
	l, err := storage.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if deps.Metrics == nil {
		deps.Metrics = metrics.Default
	}
	if cfg.FetchMaxWait <= 0 {
		cfg.FetchMaxWait = 500 * time.Millisecond
	}
	if cfg.FetchMaxBytes <= 0 {
		cfg.FetchMaxBytes = 1 << 20
	}
	p := &Partition{
		Topic: topic, ID: id, Log: l, cfg: cfg, deps: deps,
		log:      deps.Logger.With("topic", topic, "partition", id),
		leaderID: -1, hwCh: make(chan struct{}),
	}
	if hw, ok := l.ReadCheckpoint(hwCheckpointFile); ok {
		if leo := l.LogEndOffset(); hw > leo {
			hw = leo
		}
		p.hw = hw
		p.savedHW = hw
	}
	if start := l.LogStartOffset(); p.hw < start {
		p.hw = start
	}
	p.rebuildProducersLocked()
	return p, nil
}

// rebuildProducersLocked scans the log to recover each idempotent producer's
// last sequence number. Every replica stores the producer id and sequence in
// its records, so a newly elected leader de-duplicates retries exactly like
// the old one did.
func (p *Partition) rebuildProducersLocked() {
	state := map[int64]producerState{}
	off, end := p.Log.LogStartOffset(), p.Log.LogEndOffset()
	for off < end {
		recs, err := p.Log.Read(off, 4<<20, end)
		if err != nil || len(recs) == 0 {
			break
		}
		for i := range recs {
			observeProducer(state, &recs[i])
		}
		off = recs[len(recs)-1].Offset + 1
	}
	p.producers = state
}

func observeProducer(state map[int64]producerState, r *storage.Record) {
	if r.ProducerID != 0 {
		state[r.ProducerID] = producerState{lastSeq: r.Sequence, lastOffset: r.Offset}
	}
}

// State returns the replica's role, leader epoch, ISR and high watermark.
func (p *Partition) State() (Role, int32, []int32, int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.role, p.leaderEpoch, append([]int32(nil), p.isr...), p.hw
}

// HighWatermark returns the current high watermark.
func (p *Partition) HighWatermark() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hw
}

// Update applies the controller's latest view of this partition and switches
// role when needed. The metadata log is the only source of leadership.
func (p *Partition) Update(st metadata.PartitionState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	me := p.cfg.BrokerID
	p.replicas = append([]int32(nil), st.Replicas...)

	if st.Leader == me {
		if p.role == RoleLeader && p.leaderEpoch == st.LeaderEpoch {
			p.isr = append([]int32(nil), st.ISR...)
			p.isrPending = time.Time{}
			p.advanceHWLocked()
			return
		}
		p.stopLocked()
		p.becomeLeaderLocked(st)
		return
	}

	if p.role == RoleFollower && p.leaderID == st.Leader && p.leaderEpoch == st.LeaderEpoch {
		p.isr = append([]int32(nil), st.ISR...)
		return
	}
	wasLeader := p.role == RoleLeader
	p.stopLocked()
	p.leaderID = st.Leader
	p.leaderEpoch = st.LeaderEpoch
	p.isr = append([]int32(nil), st.ISR...)
	p.followers = nil
	if st.Leader < 0 {
		p.role = RoleNone
	} else {
		p.role = RoleFollower
		ctx, cancel := context.WithCancel(context.Background())
		p.stop = cancel
		go p.followLoop(ctx, st.Leader, st.LeaderEpoch)
	}
	if wasLeader {
		p.log.Info("resigned leadership", "new_leader", st.Leader, "leader_epoch", st.LeaderEpoch)
	}
	p.wakeLocked()
}

// Close stops background work and closes the log.
func (p *Partition) Close() error {
	p.mu.Lock()
	p.stopLocked()
	p.role = RoleNone
	p.wakeLocked()
	p.mu.Unlock()
	p.CheckpointHW()
	return p.Log.Close()
}

func (p *Partition) stopLocked() {
	if p.stop != nil {
		p.stop()
		p.stop = nil
	}
	p.queue = nil
}

func (p *Partition) wakeLocked() {
	close(p.hwCh)
	p.hwCh = make(chan struct{})
}

func (p *Partition) becomeLeaderLocked(st metadata.PartitionState) {
	now := time.Now()
	p.role = RoleLeader
	p.leaderID = p.cfg.BrokerID
	p.leaderEpoch = st.LeaderEpoch
	p.isr = append([]int32(nil), st.ISR...)
	p.isrPending = time.Time{}
	p.followers = map[int32]*follower{}
	for _, r := range st.Replicas {
		if r != p.cfg.BrokerID {
			p.followers[r] = &follower{leo: -1, lastCaughtUp: now}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.stop = cancel
	q := make(chan *appendReq, p.cfg.AppendQueueSize)
	p.queue = q
	go p.writer(ctx, q, st.LeaderEpoch)
	go p.isrLoop(ctx, st.LeaderEpoch)
	p.advanceHWLocked()
	p.wakeLocked()
	p.deps.Metrics.Counter("leader_elections_won").Inc()
	p.log.Info("became leader", "leader_epoch", st.LeaderEpoch, "isr", st.ISR, "leo", p.Log.LogEndOffset(), "hw", p.hw)
}

// advanceHWLocked moves the high watermark to the smallest LEO in the ISR
// (FR-7). It never moves backwards.
func (p *Partition) advanceHWLocked() {
	if p.role != RoleLeader {
		return
	}
	newHW := p.Log.LogEndOffset()
	for _, r := range p.isr {
		if r == p.cfg.BrokerID {
			continue
		}
		f, ok := p.followers[r]
		if !ok || f.leo < 0 {
			return
		}
		if f.leo < newHW {
			newHW = f.leo
		}
	}
	if newHW > p.hw {
		p.hw = newHW
		p.wakeLocked()
	}
}

// ---------------------------------------------------------------- leader: produce

// QueueDepth returns the number of queued appends.
func (p *Partition) QueueDepth() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queue)
}

// Produce appends records as leader. With acks=-1 it waits until every ISR
// member has the records (FR-8). A full append queue returns ErrBackpressure
// immediately (FR-23).
func (p *Partition) Produce(ctx context.Context, recs []storage.Record, acks int32, timeout time.Duration) (int64, error) {
	res, err := p.ProduceIdempotent(ctx, recs, acks, timeout, 0, 0)
	return res.Base, err
}

// ProduceResult is the outcome of an idempotent produce.
type ProduceResult struct {
	Base      int64 // offset of the first record (-1 if unknown for an old duplicate)
	Duplicate bool  // the batch had already been appended; nothing was written
}

// ProduceIdempotent is Produce for an idempotent producer: record i of the
// batch carries sequence baseSeq+i. If the producer's last appended sequence
// already covers the batch (a retry after a lost acknowledgement), the batch
// is acknowledged without being appended again. producerID 0 disables this.
func (p *Partition) ProduceIdempotent(ctx context.Context, recs []storage.Record, acks int32, timeout time.Duration,
	producerID, baseSeq int64) (ProduceResult, error) {
	fail := ProduceResult{Base: -1}
	p.mu.Lock()
	if p.role != RoleLeader || p.queue == nil {
		p.mu.Unlock()
		return fail, ErrNotLeader
	}
	if acks == -1 && len(p.isr) < p.cfg.MinInsyncReplicas {
		p.mu.Unlock()
		return fail, ErrNotEnoughReplicas
	}
	q, epoch := p.queue, p.leaderEpoch
	p.mu.Unlock()

	req := &appendReq{records: recs, producerID: producerID, baseSeq: baseSeq, done: make(chan appendResult, 1)}
	select {
	case q <- req:
	default:
		p.deps.Metrics.Counter("backpressure_rejections").Inc()
		return fail, ErrBackpressure
	}
	var res appendResult
	select {
	case res = <-req.done:
	case <-ctx.Done():
		return fail, ctx.Err()
	}
	if res.err != nil {
		return fail, res.err
	}
	out := ProduceResult{Base: res.base, Duplicate: res.duplicate}
	if acks != -1 {
		return out, nil
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		p.mu.Lock()
		if p.role != RoleLeader || p.leaderEpoch != epoch {
			p.mu.Unlock()
			return fail, ErrNotLeader
		}
		if p.hw > res.last {
			p.mu.Unlock()
			return out, nil
		}
		ch := p.hwCh
		p.mu.Unlock()
		select {
		case <-ch:
		case <-timer.C:
			return fail, ErrTimeout
		case <-ctx.Done():
			return fail, ctx.Err()
		}
	}
}

// writer is the single goroutine that appends to the log while this broker
// leads the partition. The queue in front of it is bounded.
func (p *Partition) writer(ctx context.Context, q chan *appendReq, epoch int32) {
	fail := func(r *appendReq) { r.done <- appendResult{err: ErrNotLeader} }
	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case r := <-q:
					fail(r)
				default:
					return
				}
			}
		case r := <-q:
			if d := p.cfg.AppendDelay; d > 0 {
				time.Sleep(d)
			}
			if ctx.Err() != nil {
				fail(r)
				continue
			}
			recs := r.records
			if r.producerID != 0 {
				p.mu.Lock()
				st, known := p.producers[r.producerID]
				p.mu.Unlock()
				n := int64(len(recs))
				if known && r.baseSeq+n-1 <= st.lastSeq {
					// Every record of this batch was appended before: the
					// producer retried after losing our acknowledgement.
					base := int64(-1)
					if r.baseSeq+n-1 == st.lastSeq {
						base = st.lastOffset - (n - 1)
					}
					p.deps.Metrics.Counter("duplicate_batches_dropped").Inc()
					r.done <- appendResult{base: base, last: st.lastOffset, duplicate: true}
					continue
				}
				if known && r.baseSeq <= st.lastSeq {
					// Partially seen batch (cannot happen with one batch in
					// flight per partition): keep only the new tail.
					skip := st.lastSeq - r.baseSeq + 1
					recs = recs[skip:]
					r.baseSeq += skip
				}
				stamped := make([]storage.Record, len(recs))
				for i := range recs {
					stamped[i] = recs[i]
					stamped[i].ProducerID = r.producerID
					stamped[i].Sequence = r.baseSeq + int64(i)
				}
				recs = stamped
			}
			base, err := p.Log.Append(recs, epoch)
			if err != nil {
				p.log.Error("append failed", "err", err)
				r.done <- appendResult{err: err}
				continue
			}
			last := base + int64(len(recs)) - 1
			r.done <- appendResult{base: base, last: last}
			p.deps.Metrics.Counter("records_appended").Add(int64(len(recs)))
			p.mu.Lock()
			if r.producerID != 0 {
				p.producers[r.producerID] = producerState{lastSeq: r.baseSeq + int64(len(recs)) - 1, lastOffset: last}
			}
			if p.role == RoleLeader && p.leaderEpoch == epoch {
				p.advanceHWLocked()
			}
			p.mu.Unlock()
		}
	}
}

// ---------------------------------------------------------------- leader: fetch

// Fetch serves a consumer read. Consumers only see records below the high
// watermark (FR-9); toLEO is for the coordinator's offset replay.
func (p *Partition) Fetch(ctx context.Context, offset int64, maxBytes int32, maxWait time.Duration, toLEO bool) (*pb.FetchResponse, error) {
	p.mu.Lock()
	if p.role != RoleLeader {
		p.mu.Unlock()
		return nil, ErrNotLeader
	}
	hw, ch := p.hw, p.hwCh
	p.mu.Unlock()

	resp := &pb.FetchResponse{}
	start, leo := p.Log.LogStartOffset(), p.Log.LogEndOffset()
	resp.LogStartOffset, resp.LogEndOffset, resp.HighWatermark = start, leo, hw
	if offset < start || offset > leo {
		resp.Code = pb.ErrorCode_OFFSET_OUT_OF_RANGE
		return resp, nil
	}
	limit := hw
	if toLEO {
		limit = leo
	}
	if offset >= limit && maxWait > 0 && !toLEO {
		t := time.NewTimer(maxWait)
		select {
		case <-ch:
		case <-t.C:
		case <-ctx.Done():
		}
		t.Stop()
		p.mu.Lock()
		if p.role != RoleLeader {
			p.mu.Unlock()
			return nil, ErrNotLeader
		}
		hw = p.hw
		p.mu.Unlock()
		limit = hw
		resp.HighWatermark = hw
		resp.LogEndOffset = p.Log.LogEndOffset()
	}
	recs, err := p.Log.Read(offset, int(maxBytes), limit)
	if err != nil {
		if errors.Is(err, storage.ErrOffsetOutOfRange) {
			resp.Code = pb.ErrorCode_OFFSET_OUT_OF_RANGE
			return resp, nil
		}
		return nil, err
	}
	resp.Records = ToPB(recs)
	return resp, nil
}

// HandleReplicaFetch serves a follower's pull. It first checks that the
// follower's log agrees with ours at the follower's last epoch; if not it
// tells the follower where to truncate (FR-10).
func (p *Partition) HandleReplicaFetch(ctx context.Context, req *pb.ReplicaFetchRequest) *pb.ReplicaFetchResponse {
	resp := &pb.ReplicaFetchResponse{DivergingEpoch: -1, DivergingEndOffset: -1}
	p.mu.Lock()
	if p.role != RoleLeader {
		p.mu.Unlock()
		resp.Code = pb.ErrorCode_NOT_LEADER
		return resp
	}
	if req.LeaderEpoch != p.leaderEpoch {
		p.mu.Unlock()
		resp.Code = pb.ErrorCode_FENCED_LEADER_EPOCH
		return resp
	}
	f, ok := p.followers[req.ReplicaId]
	if !ok {
		p.mu.Unlock()
		resp.Code = pb.ErrorCode_INVALID_REQUEST
		return resp
	}
	start, leo := p.Log.LogStartOffset(), p.Log.LogEndOffset()
	resp.LogStartOffset, resp.HighWatermark = start, p.hw
	if req.FetchOffset < start {
		p.mu.Unlock()
		resp.Code = pb.ErrorCode_OFFSET_OUT_OF_RANGE
		return resp
	}
	if req.FetchOffset > start && req.LastFetchedEpoch >= 0 {
		epoch, end := p.Log.EndOffsetForEpoch(req.LastFetchedEpoch)
		if epoch != req.LastFetchedEpoch || end < req.FetchOffset {
			p.mu.Unlock()
			resp.DivergingEpoch, resp.DivergingEndOffset = epoch, end
			return resp
		}
	}
	if req.FetchOffset > leo {
		p.mu.Unlock()
		resp.DivergingEpoch, resp.DivergingEndOffset = p.Log.LatestEpoch(), leo
		return resp
	}
	f.leo = req.FetchOffset
	if req.FetchOffset >= leo {
		f.lastCaughtUp = time.Now()
	}
	p.advanceHWLocked()
	p.mu.Unlock()

	if req.FetchOffset >= leo {
		notify := p.Log.AppendNotify()
		if p.Log.LogEndOffset() <= req.FetchOffset {
			t := time.NewTimer(p.cfg.FetchMaxWait)
			select {
			case <-notify:
			case <-t.C:
			case <-ctx.Done():
			}
			t.Stop()
		}
	}
	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		maxBytes = p.cfg.FetchMaxBytes
	}
	recs, err := p.Log.Read(req.FetchOffset, int(maxBytes), -1)
	if err != nil {
		resp.Code = pb.ErrorCode_OFFSET_OUT_OF_RANGE
		return resp
	}
	resp.Records = ToPB(recs)
	p.mu.Lock()
	resp.HighWatermark = p.hw
	p.mu.Unlock()
	return resp
}

// isrLoop shrinks the ISR when followers lag for longer than
// ReplicaLagTimeMax and expands it when they catch up (FR-7, FR-24). Changes
// are proposed to the controller, which commits them to the metadata log.
func (p *Partition) isrLoop(ctx context.Context, epoch int32) {
	t := time.NewTicker(250 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		p.mu.Lock()
		if p.role != RoleLeader || p.leaderEpoch != epoch {
			p.mu.Unlock()
			return
		}
		if !p.isrPending.IsZero() && time.Since(p.isrPending) < 5*time.Second {
			p.mu.Unlock()
			continue
		}
		now := time.Now()
		newISR := []int32{p.cfg.BrokerID}
		changed := false
		for _, r := range p.replicas {
			if r == p.cfg.BrokerID {
				continue
			}
			f := p.followers[r]
			inISR := metadata.Contains(p.isr, r)
			caughtUp := f != nil && now.Sub(f.lastCaughtUp) <= p.cfg.ReplicaLagTimeMax
			switch {
			case inISR && caughtUp:
				newISR = append(newISR, r)
			case inISR && !caughtUp:
				changed = true
				p.log.Warn("follower lagging, removing from ISR", "replica", r)
			case !inISR && f != nil && f.leo >= 0 && f.leo >= p.hw && caughtUp:
				newISR = append(newISR, r)
				changed = true
				p.log.Info("follower caught up, adding to ISR", "replica", r)
			}
		}
		if !changed {
			p.mu.Unlock()
			continue
		}
		p.isrPending = now
		p.mu.Unlock()

		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := p.deps.AlterISR(cctx, p.Topic, p.ID, epoch, newISR)
		cancel()
		if err != nil {
			p.log.Warn("AlterISR failed", "err", err)
			p.mu.Lock()
			p.isrPending = time.Time{}
			p.mu.Unlock()
		}
	}
}

// ---------------------------------------------------------------- follower

func (p *Partition) followLoop(ctx context.Context, leaderID, epoch int32) {
	backoff := 100 * time.Millisecond
	sleep := func() bool {
		t := time.NewTimer(backoff)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
			return true
		}
	}
	for ctx.Err() == nil {
		addr, ok := p.deps.BrokerAddr(leaderID)
		if !ok {
			if !sleep() {
				return
			}
			continue
		}
		cli, err := p.deps.Client(addr)
		if err != nil {
			if !sleep() {
				return
			}
			continue
		}
		req := &pb.ReplicaFetchRequest{
			Topic: p.Topic, Partition: p.ID, ReplicaId: p.cfg.BrokerID,
			FetchOffset: p.Log.LogEndOffset(), LastFetchedEpoch: p.Log.LatestEpoch(),
			MaxBytes: p.cfg.FetchMaxBytes, LeaderEpoch: epoch,
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := cli.ReplicaFetch(cctx, req)
		cancel()
		if err != nil {
			if !sleep() {
				return
			}
			continue
		}
		switch resp.Code {
		case pb.ErrorCode_OK:
			if resp.DivergingEndOffset >= 0 {
				p.truncateDiverging(resp.DivergingEpoch, resp.DivergingEndOffset)
				continue
			}
			if len(resp.Records) > 0 {
				recs := FromPB(resp.Records)
				if err := p.Log.AppendReplica(recs); err != nil {
					p.log.Warn("replica append failed", "err", err)
					if !sleep() {
						return
					}
					continue
				}
				p.mu.Lock()
				for i := range recs {
					observeProducer(p.producers, &recs[i])
				}
				p.mu.Unlock()
			}
			p.mu.Lock()
			if p.role == RoleFollower && p.leaderEpoch == epoch {
				hw := resp.HighWatermark
				if leo := p.Log.LogEndOffset(); hw > leo {
					hw = leo
				}
				if hw > p.hw {
					p.hw = hw
				}
			}
			p.mu.Unlock()
		case pb.ErrorCode_OFFSET_OUT_OF_RANGE:
			p.log.Warn("behind leader log start, resetting", "leader_log_start", resp.LogStartOffset)
			if err := p.Log.Reset(resp.LogStartOffset); err != nil {
				p.log.Error("reset failed", "err", err)
			}
			p.mu.Lock()
			p.hw = resp.LogStartOffset
			p.producers = map[int64]producerState{}
			p.mu.Unlock()
		default:
			if !sleep() {
				return
			}
		}
	}
}

// truncateDiverging cuts the follower's log back to the point where it last
// agreed with the leader.
func (p *Partition) truncateDiverging(leaderEpoch int32, leaderEnd int64) {
	target := leaderEnd
	if leaderEpoch >= 0 {
		if _, ownEnd := p.Log.EndOffsetForEpoch(leaderEpoch); ownEnd < target {
			target = ownEnd
		}
	}
	leo := p.Log.LogEndOffset()
	if target >= leo {
		return
	}
	p.log.Warn("truncating divergent log", "from", leo, "to", target, "epoch", leaderEpoch)
	if err := p.Log.Truncate(target); err != nil {
		p.log.Error("truncate failed", "err", err)
		return
	}
	p.deps.Metrics.Counter("log_truncations").Inc()
	p.mu.Lock()
	if p.hw > target {
		p.hw = target
	}
	p.rebuildProducersLocked()
	p.mu.Unlock()
}

// ---------------------------------------------------------------- housekeeping

// CheckpointHW persists the high watermark if it changed.
func (p *Partition) CheckpointHW() {
	p.mu.Lock()
	hw := p.hw
	changed := hw != p.savedHW
	p.mu.Unlock()
	if !changed {
		return
	}
	if err := p.Log.WriteCheckpoint(hwCheckpointFile, hw); err == nil {
		p.mu.Lock()
		p.savedHW = hw
		p.mu.Unlock()
	}
}
