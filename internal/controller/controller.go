// Package controller runs on the active controller (the Raft leader). It
// tracks broker liveness, elects partition leaders from the ISR, commits ISR
// changes and creates topics. Every decision goes through the Raft metadata
// log (FR-10, FR-33).
package controller

import (
	"context"
	"errors"
	"hash/fnv"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// Raft is the subset of the metadata node the controller needs.
type Raft interface {
	Apply(cmd metadata.Command, timeout time.Duration) error
	IsLeader() bool
	AddNonvoter(id int32, raftAddr string) error
}

// Config holds controller settings.
type Config struct {
	BrokerID             int32
	BrokerSessionTimeout time.Duration
	DefaultPartitions    int32
	DefaultRF            int32
	OffsetsPartitions    int32
	OffsetsRF            int32
}

const applyTimeout = 5 * time.Second

// Controller implements the Controller gRPC service.
type Controller struct {
	pb.UnimplementedControllerServer

	cfg     Config
	fsm     *metadata.FSM
	raft    Raft
	log     *slog.Logger
	metrics *metrics.Registry

	mu       sync.Mutex
	active   bool
	epoch    uint64
	lastSeen map[int32]time.Time
	dead     map[int32]bool
	cancel   context.CancelFunc

	opMu sync.Mutex // serialises read-modify-write of partition state
}

// New returns an inactive controller.
func New(cfg Config, fsm *metadata.FSM, raft Raft, log *slog.Logger, m *metrics.Registry) *Controller {
	if m == nil {
		m = metrics.Default
	}
	return &Controller{cfg: cfg, fsm: fsm, raft: raft, log: log.With("role", "controller"), metrics: m}
}

// Start activates the controller for the given epoch. prevController is the
// controller of the previous epoch; it is the most likely broker to have
// failed, so it gets a shorter grace period.
func (c *Controller) Start(ctx context.Context, epoch uint64, prevController int32) {
	ctx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	if c.cancel != nil {
		c.cancel()
	}
	c.cancel = cancel
	c.active = true
	c.epoch = epoch
	c.lastSeen = map[int32]time.Time{}
	c.dead = map[int32]bool{}
	now := time.Now()
	for _, b := range c.fsm.Brokers() {
		c.lastSeen[b.ID] = now
	}
	if prevController >= 0 && prevController != c.cfg.BrokerID {
		grace := c.cfg.BrokerSessionTimeout / 3
		c.lastSeen[prevController] = now.Add(-c.cfg.BrokerSessionTimeout + grace)
	}
	c.mu.Unlock()
	c.log.Info("controller active", "epoch", epoch)
	go c.loop(ctx)
}

// Stop deactivates the controller (on losing Raft leadership).
func (c *Controller) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	if c.active {
		c.log.Info("controller inactive", "epoch", c.epoch)
	}
	c.active = false
}

func (c *Controller) isActive() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active && c.raft.IsLeader()
}

func (c *Controller) alive(id int32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.lastSeen[id]
	return ok && !c.dead[id] && time.Since(t) <= c.cfg.BrokerSessionTimeout
}

func (c *Controller) aliveBrokers() []int32 {
	var out []int32
	for _, b := range c.fsm.Brokers() {
		if c.alive(b.ID) {
			out = append(out, b.ID)
		}
	}
	return out
}

func (c *Controller) loop(ctx context.Context) {
	t := time.NewTicker(250 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !c.isActive() {
			continue
		}
		c.checkLiveness()
		c.electOffline()
		c.ensureOffsetsTopic()
	}
}

// checkLiveness marks brokers that missed heartbeats for longer than the
// broker session timeout as dead and moves their leaderships.
func (c *Controller) checkLiveness() {
	now := time.Now()
	var newlyDead []int32
	c.mu.Lock()
	for id, t := range c.lastSeen {
		if !c.dead[id] && now.Sub(t) > c.cfg.BrokerSessionTimeout {
			c.dead[id] = true
			newlyDead = append(newlyDead, id)
		}
	}
	c.mu.Unlock()
	for _, id := range newlyDead {
		c.log.Warn("broker failed (missed heartbeats)", "broker", id)
		c.metrics.Counter("broker_failures_detected").Inc()
		c.handleBrokerFailure(id)
	}
}

func (c *Controller) handleBrokerFailure(dead int32) {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	for _, t := range c.fsm.Topics() {
		for _, ps := range t.Partitions {
			next := ps.Clone()
			changed := false
			if ps.Leader == dead {
				isr := metadata.Remove(ps.ISR, dead)
				newLeader := int32(-1)
				for _, r := range isr {
					if c.alive(r) {
						newLeader = r
						break
					}
				}
				next.Leader = newLeader
				next.LeaderEpoch = ps.LeaderEpoch + 1
				if newLeader >= 0 {
					next.ISR = isr
				}
				// With no live ISR member the partition goes offline but keeps
				// its ISR, so only an in-sync replica can lead it later.
				changed = true
			} else if metadata.Contains(ps.ISR, dead) && len(ps.ISR) > 1 {
				next.ISR = metadata.Remove(ps.ISR, dead)
				changed = true
			}
			if !changed {
				continue
			}
			if err := c.setPartition(t.Name, next); err != nil {
				c.log.Warn("failover update failed", "topic", t.Name, "partition", ps.Partition, "err", err)
				continue
			}
			if ps.Leader == dead {
				c.metrics.Counter("partition_leader_elections").Inc()
				c.log.Info("partition leader elected", "topic", t.Name, "partition", ps.Partition,
					"old_leader", dead, "new_leader", next.Leader, "leader_epoch", next.LeaderEpoch, "isr", next.ISR)
			}
		}
	}
}

// electOffline gives offline partitions a leader once an ISR member is back.
func (c *Controller) electOffline() {
	c.opMu.Lock()
	defer c.opMu.Unlock()
	for _, t := range c.fsm.Topics() {
		for _, ps := range t.Partitions {
			if ps.Leader >= 0 {
				continue
			}
			for _, r := range ps.ISR {
				if !c.alive(r) {
					continue
				}
				next := ps.Clone()
				next.Leader = r
				next.LeaderEpoch = ps.LeaderEpoch + 1
				next.ISR = []int32{r}
				if err := c.setPartition(t.Name, next); err == nil {
					c.metrics.Counter("partition_leader_elections").Inc()
					c.log.Info("offline partition back online", "topic", t.Name, "partition", ps.Partition,
						"leader", r, "leader_epoch", next.LeaderEpoch)
				}
				break
			}
		}
	}
}

func (c *Controller) ensureOffsetsTopic() {
	if _, ok := c.fsm.Topic(metadata.OffsetsTopic); ok {
		return
	}
	rf := c.cfg.OffsetsRF
	if int32(len(c.aliveBrokers())) < rf {
		return
	}
	if err := c.createTopic(metadata.OffsetsTopic, c.cfg.OffsetsPartitions, rf); err != nil &&
		!errors.Is(err, metadata.ErrTopicExists) {
		c.log.Warn("create offsets topic failed", "err", err)
		return
	}
	c.log.Info("created internal topic", "topic", metadata.OffsetsTopic)
}

func (c *Controller) setPartition(topic string, ps metadata.PartitionState) error {
	return c.raft.Apply(metadata.Command{
		Type:      metadata.CmdSetPartition,
		Partition: &metadata.SetPartition{Topic: topic, State: ps},
	}, applyTimeout)
}

func (c *Controller) createTopic(name string, partitions, rf int32) error {
	alive := c.aliveBrokers()
	sort.Slice(alive, func(i, j int) bool { return alive[i] < alive[j] })
	n := int32(len(alive))
	if partitions <= 0 || rf <= 0 {
		return errors.New("partitions and replication factor must be positive")
	}
	if n < rf {
		return errors.New("not enough live brokers for the replication factor")
	}
	h := fnv.New32a()
	h.Write([]byte(name))
	start := int32(h.Sum32() % uint32(n))
	ts := &metadata.TopicState{Name: name}
	for p := int32(0); p < partitions; p++ {
		replicas := make([]int32, rf)
		for i := int32(0); i < rf; i++ {
			replicas[i] = alive[(start+p+i)%n]
		}
		ts.Partitions = append(ts.Partitions, metadata.PartitionState{
			Partition: p, Replicas: replicas, Leader: replicas[0], LeaderEpoch: 0,
			ISR: append([]int32(nil), replicas...),
		})
	}
	return c.raft.Apply(metadata.Command{Type: metadata.CmdCreateTopic, Topic: ts}, applyTimeout)
}

// ---------------------------------------------------------------- gRPC

// BrokerHeartbeat records broker liveness and registers new brokers.
func (c *Controller) BrokerHeartbeat(ctx context.Context, req *pb.BrokerHeartbeatRequest) (*pb.BrokerHeartbeatResponse, error) {
	if !c.isActive() {
		return &pb.BrokerHeartbeatResponse{Code: pb.ErrorCode_NOT_CONTROLLER}, nil
	}
	b, known := c.fsm.Broker(req.BrokerId)
	if !known || b.Addr != req.Addr || b.RaftAddr != req.RaftAddr {
		err := c.raft.Apply(metadata.Command{Type: metadata.CmdRegisterBroker, Broker: &metadata.BrokerInfo{
			ID: req.BrokerId, Addr: req.Addr, RaftAddr: req.RaftAddr,
		}}, applyTimeout)
		if err != nil {
			return &pb.BrokerHeartbeatResponse{Code: pb.ErrorCode_NOT_CONTROLLER}, nil
		}
		c.log.Info("broker registered", "broker", req.BrokerId, "addr", req.Addr)
		if req.RaftAddr != "" {
			if err := c.raft.AddNonvoter(req.BrokerId, req.RaftAddr); err != nil {
				c.log.Warn("add non-voter failed", "broker", req.BrokerId, "err", err)
			}
		}
	}
	c.mu.Lock()
	wasDead := c.dead[req.BrokerId]
	c.lastSeen[req.BrokerId] = time.Now()
	delete(c.dead, req.BrokerId)
	epoch := c.epoch
	c.mu.Unlock()
	if wasDead {
		c.log.Info("broker back", "broker", req.BrokerId)
	}
	return &pb.BrokerHeartbeatResponse{Code: pb.ErrorCode_OK, ControllerEpoch: epoch}, nil
}

// AlterISR commits an ISR change proposed by a partition leader. The request
// is rejected if it comes from a leader of an older epoch.
func (c *Controller) AlterISR(ctx context.Context, req *pb.AlterISRRequest) (*pb.AlterISRResponse, error) {
	if !c.isActive() {
		return &pb.AlterISRResponse{Code: pb.ErrorCode_NOT_CONTROLLER}, nil
	}
	c.opMu.Lock()
	defer c.opMu.Unlock()
	ps, ok := c.fsm.Partition(req.Topic, req.Partition)
	if !ok {
		return &pb.AlterISRResponse{Code: pb.ErrorCode_UNKNOWN_TOPIC}, nil
	}
	if ps.Leader != req.LeaderId || ps.LeaderEpoch != req.LeaderEpoch {
		return &pb.AlterISRResponse{Code: pb.ErrorCode_FENCED_LEADER_EPOCH, Isr: ps.ISR}, nil
	}
	if !metadata.Contains(req.NewIsr, req.LeaderId) {
		return &pb.AlterISRResponse{Code: pb.ErrorCode_INVALID_REQUEST, Isr: ps.ISR}, nil
	}
	for _, r := range req.NewIsr {
		if !metadata.Contains(ps.Replicas, r) {
			return &pb.AlterISRResponse{Code: pb.ErrorCode_INVALID_REQUEST, Isr: ps.ISR}, nil
		}
	}
	next := ps.Clone()
	next.ISR = append([]int32(nil), req.NewIsr...)
	if err := c.setPartition(req.Topic, next); err != nil {
		return &pb.AlterISRResponse{Code: pb.ErrorCode_NOT_CONTROLLER, Isr: ps.ISR}, nil
	}
	c.metrics.Counter("isr_changes").Inc()
	c.log.Info("ISR changed", "topic", req.Topic, "partition", req.Partition, "from", ps.ISR, "to", next.ISR)
	return &pb.AlterISRResponse{Code: pb.ErrorCode_OK, Isr: next.ISR}, nil
}

// CreateTopic creates a topic with replicas spread across live brokers.
func (c *Controller) CreateTopic(ctx context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	if !c.isActive() {
		return &pb.CreateTopicResponse{Code: pb.ErrorCode_NOT_CONTROLLER}, nil
	}
	if req.Name == "" || req.Name == metadata.OffsetsTopic {
		return &pb.CreateTopicResponse{Code: pb.ErrorCode_INVALID_REQUEST, Message: "invalid topic name"}, nil
	}
	parts, rf := req.Partitions, req.ReplicationFactor
	if parts <= 0 {
		parts = c.cfg.DefaultPartitions
	}
	if rf <= 0 {
		rf = c.cfg.DefaultRF
	}
	c.opMu.Lock()
	err := c.createTopic(req.Name, parts, rf)
	c.opMu.Unlock()
	switch {
	case err == nil:
		c.log.Info("topic created", "topic", req.Name, "partitions", parts, "rf", rf)
		return &pb.CreateTopicResponse{Code: pb.ErrorCode_OK}, nil
	case errors.Is(err, metadata.ErrTopicExists):
		return &pb.CreateTopicResponse{Code: pb.ErrorCode_TOPIC_ALREADY_EXISTS, Message: err.Error()}, nil
	case errors.Is(err, metadata.ErrNotLeader):
		return &pb.CreateTopicResponse{Code: pb.ErrorCode_NOT_CONTROLLER}, nil
	default:
		return &pb.CreateTopicResponse{Code: pb.ErrorCode_INVALID_REQUEST, Message: err.Error()}, nil
	}
}
