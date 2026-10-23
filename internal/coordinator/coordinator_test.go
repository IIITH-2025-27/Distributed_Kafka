package coordinator

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// fakeRaft applies commands straight to the FSM.
type fakeRaft struct{ fsm *metadata.FSM }

func (f *fakeRaft) Apply(cmd metadata.Command, _ time.Duration) error { return f.fsm.ApplyCommand(&cmd) }
func (f *fakeRaft) VerifyLeader() error                               { return nil }

// memStore is an in-memory __consumer_offsets.
type memStore struct {
	mu   sync.Mutex
	vals [][]byte
}

func (m *memStore) NumPartitions() int32 { return 1 }
func (m *memStore) Append(_ context.Context, _ int32, _, v []byte, _ uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.vals = append(m.vals, append([]byte(nil), v...))
	return nil
}
func (m *memStore) Replay(_ context.Context, _ uint64, fn func([]byte)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, v := range m.vals {
		fn(v)
	}
	return nil
}

func setup(t *testing.T, fsm *metadata.FSM, store *memStore) *Coordinator {
	t.Helper()
	if fsm == nil {
		fsm = metadata.NewFSM()
		fsm.ApplyCommand(&metadata.Command{Type: metadata.CmdCreateTopic, Topic: &metadata.TopicState{
			Name: "orders", Partitions: make([]metadata.PartitionState, 6),
		}})
	}
	if store == nil {
		store = &memStore{}
	}
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	c := New(Config{
		RebalanceDelay: 20 * time.Millisecond, RebalanceTimeout: 2 * time.Second,
		DefaultSessionTimeout: 300 * time.Millisecond, DefaultAssignor: "sticky",
	}, fsm, &fakeRaft{fsm: fsm}, store, log, metrics.NewRegistry())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.Start(ctx, 1)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if ready, _, _ := c.state(); ready {
			return c
		}
		if time.Now().After(deadline) {
			t.Fatal("coordinator never became ready")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func join(t *testing.T, c *Coordinator, member string) *pb.JoinGroupResponse {
	t.Helper()
	resp, err := c.JoinGroup(context.Background(), &pb.JoinGroupRequest{
		GroupId: "g", MemberId: member, Topics: []string{"orders"}, SessionTimeoutMs: 300,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func ownerGenOf(resp *pb.JoinGroupResponse, partition int32) (int64, bool) {
	for _, a := range resp.Assignments {
		if a.Partition == partition {
			return a.OwnerGen, true
		}
	}
	return 0, false
}

func commit(c *Coordinator, member string, partition int32, offset, gen int64) pb.ErrorCode {
	resp, _ := c.CommitOffset(context.Background(), &pb.CommitOffsetRequest{
		GroupId: "g", Topic: "orders", Partition: partition, Offset: offset, MemberId: member, OwnerGen: gen,
	})
	return resp.Code
}

// keepAlive heartbeats for a member until stop is closed.
func keepAlive(c *Coordinator, member string, stop chan struct{}) {
	go func() {
		t := time.NewTicker(50 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				c.Heartbeat(context.Background(), &pb.HeartbeatRequest{GroupId: "g", MemberId: member})
			}
		}
	}()
}

func TestSingleMemberGetsAllPartitions(t *testing.T) {
	c := setup(t, nil, nil)
	resp := join(t, c, "")
	if resp.Code != pb.ErrorCode_OK || len(resp.Assignments) != 6 {
		t.Fatalf("code=%s assignments=%d", resp.Code, len(resp.Assignments))
	}
	for _, a := range resp.Assignments {
		if a.OwnerGen != 1 {
			t.Fatalf("first owner should get ownerGen 1, got %d", a.OwnerGen)
		}
	}
}

func TestFencingAfterSessionExpiry(t *testing.T) {
	c := setup(t, nil, nil)
	a := join(t, c, "")
	genA, _ := ownerGenOf(a, 0)
	if code := commit(c, a.MemberId, 0, 10, genA); code != pb.ErrorCode_OK {
		t.Fatalf("owner commit rejected: %s", code)
	}

	// Member A stops heartbeating (paused / zombie); B joins and stays alive.
	time.Sleep(400 * time.Millisecond)
	b := join(t, c, "")
	stop := make(chan struct{})
	defer close(stop)
	keepAlive(c, b.MemberId, stop)
	time.Sleep(100 * time.Millisecond)
	if len(b.Assignments) != 6 {
		t.Fatalf("B should own all 6 partitions after A expired, got %d", len(b.Assignments))
	}
	genB, _ := ownerGenOf(b, 0)
	if genB <= genA {
		t.Fatalf("ownerGen must increase on owner change: A=%d B=%d", genA, genB)
	}

	// The zombie's late commit is rejected.
	if code := commit(c, a.MemberId, 0, 20, genA); code != pb.ErrorCode_ERR_FENCED {
		t.Fatalf("zombie commit: got %s, want ERR_FENCED", code)
	}
	// So is a commit from the right member with an old generation.
	if code := commit(c, b.MemberId, 0, 20, genB-1); code != pb.ErrorCode_ERR_FENCED {
		t.Fatalf("stale ownerGen commit: got %s, want ERR_FENCED", code)
	}
	if code := commit(c, b.MemberId, 0, 20, genB); code != pb.ErrorCode_OK {
		t.Fatalf("current owner commit: %s", code)
	}
	off, _ := c.FetchOffset(context.Background(), &pb.FetchOffsetRequest{GroupId: "g", Topic: "orders", Partition: 0})
	if off.Offset != 20 {
		t.Fatalf("committed offset = %d, want 20", off.Offset)
	}
}

func TestFencingSurvivesCoordinatorFailover(t *testing.T) {
	fsm := metadata.NewFSM()
	fsm.ApplyCommand(&metadata.Command{Type: metadata.CmdCreateTopic, Topic: &metadata.TopicState{
		Name: "orders", Partitions: make([]metadata.PartitionState, 6),
	}})
	store := &memStore{}
	c1 := setup(t, fsm, store)
	a := join(t, c1, "")
	genA, _ := ownerGenOf(a, 0)
	commit(c1, a.MemberId, 0, 5, genA)
	time.Sleep(400 * time.Millisecond) // A expires
	b := join(t, c1, "")
	genB, _ := ownerGenOf(b, 0)
	c1.Stop()

	// A new coordinator restores state from the metadata log and offsets topic.
	c2 := setup(t, fsm, store)
	if code := commit(c2, a.MemberId, 0, 99, genA); code != pb.ErrorCode_ERR_FENCED {
		t.Fatalf("zombie commit after failover: got %s, want ERR_FENCED", code)
	}
	if code := commit(c2, b.MemberId, 0, 7, genB); code != pb.ErrorCode_OK {
		t.Fatalf("owner commit after failover: %s", code)
	}
	gs, _ := fsm.Group("g")
	if gs.Owners[metadata.TPKey("orders", 0)].OwnerGen != genB {
		t.Fatalf("ownerGen changed across failover")
	}
	off, _ := c2.FetchOffset(context.Background(), &pb.FetchOffsetRequest{GroupId: "g", Topic: "orders", Partition: 0})
	if off.Offset != 7 {
		t.Fatalf("committed offset after failover = %d, want 7", off.Offset)
	}
}

func TestGracefulLeaveReassigns(t *testing.T) {
	c := setup(t, nil, nil)
	a := join(t, c, "")
	stopA := make(chan struct{})
	keepAlive(c, a.MemberId, stopA)

	done := make(chan *pb.JoinGroupResponse, 1)
	go func() {
		resp, _ := c.JoinGroup(context.Background(), &pb.JoinGroupRequest{
			GroupId: "g", Topics: []string{"orders"}, SessionTimeoutMs: 300,
		})
		done <- resp
	}()
	// A sees the rebalance on its next heartbeat and rejoins.
	time.Sleep(100 * time.Millisecond)
	a2 := join(t, c, a.MemberId)
	b := <-done
	if len(a2.Assignments)+len(b.Assignments) != 6 || len(b.Assignments) != 3 {
		t.Fatalf("split = %d/%d, want 3/3", len(a2.Assignments), len(b.Assignments))
	}
	stopB := make(chan struct{})
	defer close(stopB)
	keepAlive(c, b.MemberId, stopB)

	close(stopA)
	start := time.Now()
	c.LeaveGroup(context.Background(), &pb.LeaveGroupRequest{GroupId: "g", MemberId: a.MemberId})
	b2 := join(t, c, b.MemberId)
	if len(b2.Assignments) != 6 {
		t.Fatalf("B should own all partitions after A left, got %d", len(b2.Assignments))
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("rebalance after graceful leave took %v", d)
	}
}
