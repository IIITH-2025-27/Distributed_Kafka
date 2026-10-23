// Package client contains the producer, consumer and admin client libraries.
package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/rpc"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// Cluster caches cluster metadata fetched from any reachable broker.
type Cluster struct {
	bootstrap []string
	Pool      *rpc.Pool

	mu      sync.RWMutex
	brokers map[int32]string
	ctrlID  int32
	epoch   uint64
	topics  map[string][]*pb.PartitionMetadata
	fetched time.Time
}

// NewCluster parses a comma-separated broker list.
func NewCluster(brokers string) *Cluster {
	var bs []string
	for _, b := range strings.Split(brokers, ",") {
		if b = strings.TrimSpace(b); b != "" {
			bs = append(bs, b)
		}
	}
	return &Cluster{bootstrap: bs, Pool: rpc.NewPool(), brokers: map[int32]string{}, ctrlID: -1,
		topics: map[string][]*pb.PartitionMetadata{}}
}

// Close releases connections.
func (c *Cluster) Close() { c.Pool.Close() }

func (c *Cluster) candidates() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	seen := map[string]bool{}
	var out []string
	add := func(a string) {
		if a != "" && !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	if a, ok := c.brokers[c.ctrlID]; ok {
		add(a)
	}
	for _, a := range c.brokers {
		add(a)
	}
	for _, a := range c.bootstrap {
		add(a)
	}
	return out
}

// Refresh reloads metadata. It prefers the broker with the newest controller
// epoch, since followers' metadata can lag slightly.
func (c *Cluster) Refresh(ctx context.Context) error {
	var best *pb.MetadataResponse
	var lastErr error
	for _, addr := range c.candidates() {
		cli, err := c.Pool.Broker(addr)
		if err != nil {
			lastErr = err
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cli.Metadata(cctx, &pb.MetadataRequest{})
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		if best == nil || resp.ControllerEpoch > best.ControllerEpoch {
			best = resp
		}
		if best.ControllerId >= 0 && len(best.Brokers) > 0 {
			break
		}
	}
	if best == nil {
		if lastErr == nil {
			lastErr = errors.New("no brokers configured")
		}
		return fmt.Errorf("metadata: %w", lastErr)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.brokers = map[int32]string{}
	for _, b := range best.Brokers {
		c.brokers[b.Id] = b.Addr
	}
	c.ctrlID = best.ControllerId
	c.epoch = best.ControllerEpoch
	c.topics = map[string][]*pb.PartitionMetadata{}
	for _, t := range best.Topics {
		c.topics[t.Name] = t.Partitions
	}
	c.fetched = time.Now()
	return nil
}

func (c *Cluster) ensure(ctx context.Context) error {
	c.mu.RLock()
	fresh := !c.fetched.IsZero()
	c.mu.RUnlock()
	if fresh {
		return nil
	}
	return c.Refresh(ctx)
}

// Partitions returns the number of partitions of topic.
func (c *Cluster) Partitions(ctx context.Context, topic string) (int32, error) {
	if err := c.ensure(ctx); err != nil {
		return 0, err
	}
	c.mu.RLock()
	n := len(c.topics[topic])
	c.mu.RUnlock()
	if n == 0 {
		if err := c.Refresh(ctx); err != nil {
			return 0, err
		}
		c.mu.RLock()
		n = len(c.topics[topic])
		c.mu.RUnlock()
	}
	if n == 0 {
		return 0, fmt.Errorf("unknown topic %q", topic)
	}
	return int32(n), nil
}

// Leader returns the address of a partition's leader.
func (c *Cluster) Leader(ctx context.Context, topic string, partition int32) (string, error) {
	if err := c.ensure(ctx); err != nil {
		return "", err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	parts := c.topics[topic]
	if int(partition) >= len(parts) {
		return "", fmt.Errorf("unknown partition %s-%d", topic, partition)
	}
	pm := parts[partition]
	addr, ok := c.brokers[pm.Leader]
	if pm.Leader < 0 || !ok {
		return "", fmt.Errorf("%s-%d has no leader", topic, partition)
	}
	return addr, nil
}

// PartitionInfo returns cached metadata for one partition.
func (c *Cluster) PartitionInfo(topic string, partition int32) (*pb.PartitionMetadata, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	parts := c.topics[topic]
	if int(partition) >= len(parts) {
		return nil, false
	}
	return parts[partition], true
}

// Controller returns the active controller's ID and address.
func (c *Cluster) Controller(ctx context.Context) (int32, string, error) {
	if err := c.ensure(ctx); err != nil {
		return -1, "", err
	}
	c.mu.RLock()
	id := c.ctrlID
	addr, ok := c.brokers[id]
	c.mu.RUnlock()
	if !ok {
		if err := c.Refresh(ctx); err != nil {
			return -1, "", err
		}
		c.mu.RLock()
		id = c.ctrlID
		addr, ok = c.brokers[id]
		c.mu.RUnlock()
		if !ok {
			return -1, "", errors.New("no active controller")
		}
	}
	return id, addr, nil
}

// BrokerAddr returns a broker's address by ID.
func (c *Cluster) BrokerAddr(id int32) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	a, ok := c.brokers[id]
	return a, ok
}

// BrokerIDs returns every known broker ID.
func (c *Cluster) BrokerIDs() []int32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]int32, 0, len(c.brokers))
	for id := range c.brokers {
		out = append(out, id)
	}
	return out
}

// Topics returns the cached topic metadata.
func (c *Cluster) Topics() map[string][]*pb.PartitionMetadata {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string][]*pb.PartitionMetadata, len(c.topics))
	for k, v := range c.topics {
		out[k] = v
	}
	return out
}

// Coordinator returns a client for the group coordinator, which runs on the
// active controller (FR-39).
func (c *Cluster) Coordinator(ctx context.Context) (pb.GroupCoordinatorClient, string, error) {
	_, addr, err := c.Controller(ctx)
	if err != nil {
		return nil, "", err
	}
	cli, err := c.Pool.Coordinator(addr)
	return cli, addr, err
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
