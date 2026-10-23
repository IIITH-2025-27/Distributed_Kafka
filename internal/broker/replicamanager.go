package broker

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/replication"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/storage"
)

// ReplicaManager keeps this broker's partition replicas in line with the
// metadata log: it opens replicas assigned to this broker and tells each one
// who leads it.
type ReplicaManager struct {
	brokerID int32
	dataDir  string
	logOpts  storage.Options
	cfg      replication.Config
	deps     replication.Deps
	fsm      *metadata.FSM
	log      *slog.Logger

	fsyncInterval time.Duration

	mu    sync.RWMutex
	parts map[string]*replication.Partition
}

func newReplicaManager(brokerID int32, dataDir string, logOpts storage.Options, fsyncInterval time.Duration,
	cfg replication.Config, deps replication.Deps, fsm *metadata.FSM, log *slog.Logger) *ReplicaManager {
	return &ReplicaManager{
		brokerID: brokerID, dataDir: filepath.Join(dataDir, "logs"), logOpts: logOpts, cfg: cfg, deps: deps,
		fsm: fsm, log: log, fsyncInterval: fsyncInterval, parts: map[string]*replication.Partition{},
	}
}

// Get returns the local replica of a partition, or nil.
func (rm *ReplicaManager) Get(topic string, partition int32) *replication.Partition {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	return rm.parts[metadata.TPKey(topic, partition)]
}

// Run reconciles on every metadata change and runs housekeeping until ctx ends.
func (rm *ReplicaManager) Run(ctx context.Context) {
	changes := rm.fsm.Subscribe()
	rm.reconcile()
	reconcileTick := time.NewTicker(time.Second)
	defer reconcileTick.Stop()
	syncEvery := rm.fsyncInterval
	if syncEvery <= 0 {
		syncEvery = time.Second
	}
	syncTick := time.NewTicker(syncEvery)
	defer syncTick.Stop()
	retentionTick := time.NewTicker(30 * time.Second)
	defer retentionTick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-changes:
			rm.reconcile()
		case <-reconcileTick.C:
			rm.reconcile()
		case <-syncTick.C:
			for _, p := range rm.all() {
				if rm.logOpts.FsyncPolicy == storage.FsyncInterval {
					if err := p.Log.Sync(); err != nil {
						rm.log.Error("fsync failed", "topic", p.Topic, "partition", p.ID, "err", err)
					}
				}
				p.CheckpointHW()
			}
		case <-retentionTick.C:
			now := time.Now()
			for _, p := range rm.all() {
				if n, err := p.Log.ApplyRetention(now); err != nil {
					rm.log.Error("retention failed", "topic", p.Topic, "partition", p.ID, "err", err)
				} else if n > 0 {
					rm.log.Info("deleted old segments", "topic", p.Topic, "partition", p.ID, "segments", n)
				}
			}
		}
	}
}

func (rm *ReplicaManager) all() []*replication.Partition {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	out := make([]*replication.Partition, 0, len(rm.parts))
	for _, p := range rm.parts {
		out = append(out, p)
	}
	return out
}

func (rm *ReplicaManager) reconcile() {
	for _, t := range rm.fsm.Topics() {
		for _, ps := range t.Partitions {
			if !metadata.Contains(ps.Replicas, rm.brokerID) {
				continue
			}
			p, err := rm.getOrOpen(t.Name, ps.Partition)
			if err != nil {
				rm.log.Error("open replica failed", "topic", t.Name, "partition", ps.Partition, "err", err)
				continue
			}
			p.Update(ps)
		}
	}
}

func (rm *ReplicaManager) getOrOpen(topic string, partition int32) (*replication.Partition, error) {
	key := metadata.TPKey(topic, partition)
	rm.mu.RLock()
	p, ok := rm.parts[key]
	rm.mu.RUnlock()
	if ok {
		return p, nil
	}
	rm.mu.Lock()
	defer rm.mu.Unlock()
	if p, ok := rm.parts[key]; ok {
		return p, nil
	}
	dir := filepath.Join(rm.dataDir, fmt.Sprintf("%s-%d", topic, partition))
	p, err := replication.NewPartition(topic, partition, dir, rm.logOpts, rm.cfg, rm.deps)
	if err != nil {
		return nil, err
	}
	rm.parts[key] = p
	return p, nil
}

// Close closes every replica.
func (rm *ReplicaManager) Close() {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	for k, p := range rm.parts {
		if err := p.Close(); err != nil {
			rm.log.Error("close replica failed", "partition", k, "err", err)
		}
	}
	rm.parts = map[string]*replication.Partition{}
}
