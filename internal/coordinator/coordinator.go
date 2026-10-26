// Package coordinator implements the consumer group coordinator: membership,
// heartbeats, rebalancing, ownership generations, fenced offset commits and
// offset storage in __consumer_offsets (FR-11 .. FR-20, FR-35 .. FR-40).
package coordinator

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/rpc"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// Raft is the subset of the metadata node the coordinator needs.
type Raft interface {
	Apply(cmd metadata.Command, timeout time.Duration) error
	VerifyLeader() error
}

// OffsetStore reads and writes the __consumer_offsets topic.
type OffsetStore interface {
	NumPartitions() int32
	Append(ctx context.Context, partition int32, key, value []byte, epoch uint64) error
	Replay(ctx context.Context, epoch uint64, fn func(value []byte)) error
}

// Config holds coordinator settings.
type Config struct {
	RebalanceDelay        time.Duration
	RebalanceTimeout      time.Duration
	DefaultSessionTimeout time.Duration
	DefaultAssignor       string
}

// offsetRecord is the value stored in __consumer_offsets.
type offsetRecord struct {
	Group     string `json:"group"`
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	MemberID  string `json:"member_id"`
	OwnerGen  int64  `json:"owner_gen"`
	Epoch     uint64 `json:"controller_epoch"`
}

type offsetKey struct {
	group string
	tp    string
}

// Coordinator implements the GroupCoordinator gRPC service. It only serves
// while this broker is the active controller.
type Coordinator struct {
	pb.UnimplementedGroupCoordinatorServer

	cfg     Config
	fsm     *metadata.FSM
	raft    Raft
	store   OffsetStore
	log     *slog.Logger
	metrics *metrics.Registry

	mu      sync.RWMutex
	ready   bool
	epoch   uint64
	stopped chan struct{}
	cancel  context.CancelFunc
	groups  map[string]*groupHandle

	offMu   sync.RWMutex
	offsets map[offsetKey]int64
}

type groupHandle struct {
	mu sync.Mutex
	g  *group
}

// New returns an inactive coordinator.
func New(cfg Config, fsm *metadata.FSM, raft Raft, store OffsetStore, log *slog.Logger, m *metrics.Registry) *Coordinator {
	if m == nil {
		m = metrics.Default
	}
	if cfg.DefaultAssignor == "" {
		cfg.DefaultAssignor = "sticky"
	}
	stopped := make(chan struct{})
	close(stopped)
	return &Coordinator{
		cfg: cfg, fsm: fsm, raft: raft, store: store, log: log.With("role", "coordinator"), metrics: m,
		stopped: stopped, groups: map[string]*groupHandle{}, offsets: map[offsetKey]int64{},
	}
}

// Start activates the coordinator for a controller epoch. Before serving it
// restores groups (members, assignments, ownerGen) from the metadata log and
// rebuilds the offset cache from __consumer_offsets (FR-35).
func (c *Coordinator) Start(parent context.Context, epoch uint64) {
	ctx, cancel := context.WithCancel(parent)
	c.mu.Lock()
	if c.cancel != nil {
		c.cancel()
	}
	c.cancel = cancel
	c.ready = false
	c.epoch = epoch
	c.stopped = make(chan struct{})
	c.mu.Unlock()
	go c.run(ctx, epoch)
}

// Stop deactivates the coordinator immediately (FR-37).
func (c *Coordinator) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	if c.ready {
		c.log.Info("coordinator stopped", "epoch", c.epoch)
	}
	c.ready = false
	select {
	case <-c.stopped:
	default:
		close(c.stopped)
	}
	c.groups = map[string]*groupHandle{}
}

func (c *Coordinator) run(ctx context.Context, epoch uint64) {
	start := time.Now()
	offsets := map[offsetKey]int64{}
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return
		}
		err := c.store.Replay(ctx, epoch, func(value []byte) {
			var r offsetRecord
			if json.Unmarshal(value, &r) == nil {
				offsets[offsetKey{r.Group, metadata.TPKey(r.Topic, r.Partition)}] = r.Offset
			}
		})
		if err == nil {
			break
		}
		if attempt%10 == 0 {
			c.log.Warn("offset replay failed, retrying", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
	now := time.Now()
	groups := map[string]*groupHandle{}
	for _, gs := range c.fsm.Groups() {
		groups[gs.ID] = &groupHandle{g: restoreGroup(gs, c.cfg.DefaultSessionTimeout, now)}
	}
	c.offMu.Lock()
	c.offsets = offsets
	c.offMu.Unlock()
	c.mu.Lock()
	if ctx.Err() != nil {
		c.mu.Unlock()
		return
	}
	c.groups = groups
	c.ready = true
	ngroups := len(groups)
	c.mu.Unlock()
	c.metrics.Timer("coordinator_restore").Observe(time.Since(start))
	c.log.Info("coordinator ready", "epoch", epoch, "groups", ngroups, "offsets", len(offsets),
		"restore_ms", time.Since(start).Milliseconds())

	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		c.mu.RLock()
		hs := make([]*groupHandle, 0, len(c.groups))
		for _, h := range c.groups {
			hs = append(hs, h)
		}
		c.mu.RUnlock()
		for _, h := range hs {
			c.tick(h)
		}
	}
}

func (c *Coordinator) state() (bool, uint64, chan struct{}) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ready, c.epoch, c.stopped
}

func (c *Coordinator) handle(id string, create bool) *groupHandle {
	c.mu.RLock()
	h, ok := c.groups[id]
	c.mu.RUnlock()
	if ok || !create {
		return h
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if h, ok = c.groups[id]; ok {
		return h
	}
	h = &groupHandle{g: newGroup(id)}
	c.groups[id] = h
	return h
}

// tick expires dead members and completes rebalances.
func (c *Coordinator) tick(h *groupHandle) {
	h.mu.Lock()
	defer h.mu.Unlock()
	g := h.g
	now := time.Now()
	if gone := g.expire(now); len(gone) > 0 {
		for _, id := range gone {
			c.log.Warn("member session expired", "group", g.id, "member", id)
			c.metrics.Counter("members_expired").Inc()
		}
		g.trigger("session_timeout:"+gone[0], now, c.cfg.RebalanceTimeout, false)
	}
	if g.phase == phaseStable && c.partitionsChanged(g) {
		g.trigger("metadata_change", now, c.cfg.RebalanceTimeout, false)
	}
	if !g.readyToComplete(now, c.cfg.RebalanceDelay) {
		return
	}
	for id := range g.live {
		if !g.joined[id] {
			c.log.Warn("member did not rejoin in time", "group", g.id, "member", id)
			delete(g.live, id)
		}
	}
	c.complete(g, now)
}

// partitionsChanged reports whether a subscribed topic now has partitions
// that nobody owns (for example a topic created after the members joined).
func (c *Coordinator) partitionsChanged(g *group) bool {
	for t, n := range c.partitionsFor(g) {
		for p := int32(0); p < n; p++ {
			if o, ok := g.gs.Owners[metadata.TPKey(t, p)]; !ok || o.MemberID == "" {
				return true
			}
		}
	}
	return false
}

func (c *Coordinator) partitionsFor(g *group) map[string]int32 {
	out := map[string]int32{}
	for _, m := range g.live {
		for _, t := range m.topics {
			if n := c.fsm.PartitionCount(t); n > 0 {
				out[t] = n
			}
		}
	}
	return out
}

// complete finishes a rebalance: it computes the new generation, commits it
// to the metadata log, and releases the members waiting in JoinGroup.
func (c *Coordinator) complete(g *group, now time.Time) {
	strategy := g.gs.Assignor
	if strategy == "" {
		strategy = c.cfg.DefaultAssignor
	}
	next, err := g.nextState(strategy, c.partitionsFor(g))
	if err != nil {
		c.log.Error("assignment failed", "group", g.id, "err", err)
		next, _ = g.nextState(c.cfg.DefaultAssignor, c.partitionsFor(g))
	}
	if err := c.raft.Apply(metadata.Command{Type: metadata.CmdPutGroup, Group: next}, 5*time.Second); err != nil {
		c.log.Warn("persisting rebalance failed, will retry", "group", g.id, "err", err)
		g.rebalanceStart = now
		g.deadline = now.Add(c.cfg.RebalanceTimeout)
		return
	}
	g.gs = next
	if len(g.live) == 0 {
		g.phase = phaseEmpty
	} else {
		g.phase = phaseStable
	}
	for _, m := range g.live {
		m.lastHeartbeat = now
	}
	close(g.round)
	g.lastDetected, g.lastCompleted, g.lastReason = g.detectedAt, now, g.reason
	dur := now.Sub(g.detectedAt)
	c.metrics.Counter("rebalances").Inc()
	c.metrics.Timer("rebalance_duration").Observe(dur)
	c.log.Info("rebalance complete", "group", g.id, "generation", next.Generation, "members", len(g.live),
		"reason", g.reason, "duration_ms", dur.Milliseconds(), "assignment", summarize(next))
}

func summarize(gs *metadata.GroupState) map[string][]string {
	out := map[string][]string{}
	for k, o := range gs.Owners {
		if o.MemberID != "" {
			out[o.MemberID] = append(out[o.MemberID], k)
		}
	}
	for _, v := range out {
		sort.Strings(v)
	}
	return out
}

func offsetsPartition(group string, n int32) int32 {
	if n <= 0 {
		return 0
	}
	h := fnv.New32a()
	h.Write([]byte(group))
	return int32(h.Sum32() % uint32(n))
}

// ---------------------------------------------------------------- gRPC

// JoinGroup adds a member (or re-admits a known one) and blocks until the
// rebalance it triggered completes.
func (c *Coordinator) JoinGroup(ctx context.Context, req *pb.JoinGroupRequest) (*pb.JoinGroupResponse, error) {
	ready, _, stopped := c.state()
	if !ready {
		return &pb.JoinGroupResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR}, nil
	}
	if req.GroupId == "" || len(req.Topics) == 0 {
		return &pb.JoinGroupResponse{Code: pb.ErrorCode_INVALID_REQUEST, Message: "group_id and topics are required"}, nil
	}
	session := time.Duration(req.SessionTimeoutMs) * time.Millisecond
	if session <= 0 {
		session = c.cfg.DefaultSessionTimeout
	}
	h := c.handle(req.GroupId, true)
	h.mu.Lock()
	g := h.g
	now := time.Now()
	mid := req.MemberId
	m, known := g.live[mid]
	switch {
	case mid == "" || !known:
		if mid == "" {
			mid = newMemberID()
		}
		g.live[mid] = &member{topics: append([]string(nil), req.Topics...), sessionTimeout: session, lastHeartbeat: now}
		if req.Assignor != "" && g.gs.Generation == 0 {
			g.gs.Assignor = req.Assignor
		}
		c.log.Info("member joining", "group", g.id, "member", mid)
		g.trigger("join:"+mid, now, c.cfg.RebalanceTimeout, true)
	case !sameTopics(m.topics, req.Topics):
		m.topics = append([]string(nil), req.Topics...)
		m.lastHeartbeat = now
		g.trigger("subscription_change:"+mid, now, c.cfg.RebalanceTimeout, true)
	default:
		m.lastHeartbeat = now
		m.sessionTimeout = session
		if g.phase == phaseStable {
			// Known member, nothing changed: hand back the current assignment.
			resp := &pb.JoinGroupResponse{Code: pb.ErrorCode_OK, MemberId: mid,
				Generation: g.gs.Generation, Assignments: g.assignmentFor(mid)}
			h.mu.Unlock()
			return resp, nil
		}
		if g.phase == phaseEmpty {
			g.trigger("rejoin:"+mid, now, c.cfg.RebalanceTimeout, false)
		}
	}
	g.joined[mid] = true
	round := g.round
	h.mu.Unlock()

	wait := time.NewTimer(c.cfg.RebalanceTimeout + 5*time.Second)
	defer wait.Stop()
	select {
	case <-round:
	case <-stopped:
		return &pb.JoinGroupResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-wait.C:
		return &pb.JoinGroupResponse{Code: pb.ErrorCode_REBALANCE_IN_PROGRESS, MemberId: mid}, nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	g = h.g
	if _, ok := g.live[mid]; !ok {
		return &pb.JoinGroupResponse{Code: pb.ErrorCode_UNKNOWN_MEMBER}, nil
	}
	if g.phase == phasePreparing {
		return &pb.JoinGroupResponse{Code: pb.ErrorCode_REBALANCE_IN_PROGRESS, MemberId: mid}, nil
	}
	return &pb.JoinGroupResponse{Code: pb.ErrorCode_OK, MemberId: mid,
		Generation: g.gs.Generation, Assignments: g.assignmentFor(mid)}, nil
}

// Heartbeat keeps a member alive and tells it when to rejoin.
func (c *Coordinator) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if ready, _, _ := c.state(); !ready {
		return &pb.HeartbeatResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR}, nil
	}
	h := c.handle(req.GroupId, false)
	if h == nil {
		return &pb.HeartbeatResponse{Code: pb.ErrorCode_UNKNOWN_MEMBER}, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g := h.g
	m, ok := g.live[req.MemberId]
	if !ok {
		return &pb.HeartbeatResponse{Code: pb.ErrorCode_UNKNOWN_MEMBER}, nil
	}
	m.lastHeartbeat = time.Now()
	if g.phase == phasePreparing {
		return &pb.HeartbeatResponse{Code: pb.ErrorCode_REBALANCE_IN_PROGRESS}, nil
	}
	if req.Generation != g.gs.Generation {
		return &pb.HeartbeatResponse{Code: pb.ErrorCode_ILLEGAL_GENERATION}, nil
	}
	return &pb.HeartbeatResponse{Code: pb.ErrorCode_OK}, nil
}

// LeaveGroup removes a member gracefully and triggers a rebalance.
func (c *Coordinator) LeaveGroup(ctx context.Context, req *pb.LeaveGroupRequest) (*pb.LeaveGroupResponse, error) {
	if ready, _, _ := c.state(); !ready {
		return &pb.LeaveGroupResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR}, nil
	}
	h := c.handle(req.GroupId, false)
	if h == nil {
		return &pb.LeaveGroupResponse{Code: pb.ErrorCode_UNKNOWN_MEMBER}, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g := h.g
	if _, ok := g.live[req.MemberId]; !ok {
		return &pb.LeaveGroupResponse{Code: pb.ErrorCode_UNKNOWN_MEMBER}, nil
	}
	delete(g.live, req.MemberId)
	delete(g.joined, req.MemberId)
	c.log.Info("member left", "group", g.id, "member", req.MemberId)
	g.trigger("leave:"+req.MemberId, time.Now(), c.cfg.RebalanceTimeout, false)
	return &pb.LeaveGroupResponse{Code: pb.ErrorCode_OK}, nil
}

// CommitOffset stores an offset if, and only if, the request comes from the
// partition's current owner with the current ownerGen (FR-16, FR-17). The
// group lock is held across the write so a rebalance cannot slip in between
// the check and the write.
func (c *Coordinator) CommitOffset(ctx context.Context, req *pb.CommitOffsetRequest) (*pb.CommitOffsetResponse, error) {
	ready, epoch, _ := c.state()
	if !ready {
		return &pb.CommitOffsetResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR}, nil
	}
	key := metadata.TPKey(req.Topic, req.Partition)
	h := c.handle(req.GroupId, false)
	if h == nil {
		c.metrics.Counter("fenced_commits").Inc()
		return &pb.CommitOffsetResponse{Code: pb.ErrorCode_ERR_FENCED, Message: "unknown group"}, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g := h.g
	if !checkCommit(g, req.MemberId, key, req.OwnerGen) {
		c.metrics.Counter("fenced_commits").Inc()
		owner := g.gs.Owners[key]
		c.log.Warn("commit fenced", "group", g.id, "member", req.MemberId, "partition", key,
			"owner_gen", req.OwnerGen, "current_owner", owner.MemberID, "current_owner_gen", owner.OwnerGen)
		return &pb.CommitOffsetResponse{Code: pb.ErrorCode_ERR_FENCED,
			Message: "not the current owner or stale ownerGen"}, nil
	}
	// A coordinator that lost its majority must not vouch for ownership.
	if err := c.raft.VerifyLeader(); err != nil {
		return &pb.CommitOffsetResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR}, nil
	}
	val, _ := json.Marshal(offsetRecord{
		Group: req.GroupId, Topic: req.Topic, Partition: req.Partition, Offset: req.Offset,
		MemberID: req.MemberId, OwnerGen: req.OwnerGen, Epoch: epoch,
	})
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	part := offsetsPartition(req.GroupId, c.store.NumPartitions())
	if err := c.store.Append(cctx, part, []byte(req.GroupId), val, epoch); err != nil {
		code := rpc.CodeOf(err)
		if code == pb.ErrorCode_ERR_STALE_CONTROLLER {
			code = pb.ErrorCode_ERR_NOT_COORDINATOR
		}
		return &pb.CommitOffsetResponse{Code: code, Message: err.Error()}, nil
	}
	c.offMu.Lock()
	c.offsets[offsetKey{req.GroupId, key}] = req.Offset
	c.offMu.Unlock()
	c.metrics.Counter("offset_commits").Inc()
	return &pb.CommitOffsetResponse{Code: pb.ErrorCode_OK}, nil
}

// FetchOffset returns the last committed offset, or -1.
func (c *Coordinator) FetchOffset(ctx context.Context, req *pb.FetchOffsetRequest) (*pb.FetchOffsetResponse, error) {
	if ready, _, _ := c.state(); !ready {
		return &pb.FetchOffsetResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR, Offset: -1}, nil
	}
	c.offMu.RLock()
	off, ok := c.offsets[offsetKey{req.GroupId, metadata.TPKey(req.Topic, req.Partition)}]
	c.offMu.RUnlock()
	if !ok {
		off = -1
	}
	return &pb.FetchOffsetResponse{Code: pb.ErrorCode_OK, Offset: off}, nil
}

// DescribeGroup reports a group's members, ownership and committed offsets.
func (c *Coordinator) DescribeGroup(ctx context.Context, req *pb.DescribeGroupRequest) (*pb.DescribeGroupResponse, error) {
	ready, epoch, _ := c.state()
	if !ready {
		return &pb.DescribeGroupResponse{Code: pb.ErrorCode_ERR_NOT_COORDINATOR}, nil
	}
	h := c.handle(req.GroupId, false)
	if h == nil {
		return &pb.DescribeGroupResponse{Code: pb.ErrorCode_OK, State: "Dead", ControllerEpoch: epoch}, nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g := h.g
	resp := &pb.DescribeGroupResponse{
		Code: pb.ErrorCode_OK, State: g.phase.String(), Generation: g.gs.Generation,
		LastRebalanceReason: g.lastReason, ControllerEpoch: epoch,
	}
	if !g.lastDetected.IsZero() {
		resp.LastRebalanceDetectedMs = g.lastDetected.UnixMilli()
		resp.LastRebalanceCompletedMs = g.lastCompleted.UnixMilli()
	}
	ids := make([]string, 0, len(g.live))
	for id := range g.live {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		resp.Members = append(resp.Members, &pb.MemberInfo{MemberId: id, Topics: g.live[id].topics})
	}
	keys := make([]string, 0, len(g.gs.Owners))
	for k := range g.gs.Owners {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		ti, pi, _ := metadata.ParseTPKey(keys[i])
		tj, pj, _ := metadata.ParseTPKey(keys[j])
		if ti != tj {
			return ti < tj
		}
		return pi < pj
	})
	c.offMu.RLock()
	defer c.offMu.RUnlock()
	for _, k := range keys {
		o := g.gs.Owners[k]
		t, p, err := metadata.ParseTPKey(k)
		if err != nil {
			continue
		}
		committed, ok := c.offsets[offsetKey{g.id, k}]
		if !ok {
			committed = -1
		}
		resp.Ownership = append(resp.Ownership, &pb.OwnershipInfo{
			Topic: t, Partition: p, MemberId: o.MemberID, OwnerGen: o.OwnerGen, CommittedOffset: committed,
		})
	}
	return resp, nil
}
