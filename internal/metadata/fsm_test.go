package metadata

import (
	"bytes"
	"io"
	"testing"

	"github.com/hashicorp/raft"
)

func topic() *TopicState {
	return &TopicState{Name: "orders", Partitions: []PartitionState{
		{Partition: 0, Replicas: []int32{0, 1, 2}, Leader: 0, LeaderEpoch: 0, ISR: []int32{0, 1, 2}},
	}}
}

func TestControllerEpochNeverGoesBack(t *testing.T) {
	f := NewFSM()
	if err := f.ApplyCommand(&Command{Type: CmdControllerElected, Controller: &ControllerElected{Epoch: 5, ControllerID: 1}}); err != nil {
		t.Fatal(err)
	}
	err := f.ApplyCommand(&Command{Type: CmdControllerElected, Controller: &ControllerElected{Epoch: 4, ControllerID: 2}})
	if err != ErrStaleControllerEpoch {
		t.Fatalf("want stale epoch error, got %v", err)
	}
	if e, id := f.Controller(); e != 5 || id != 1 {
		t.Fatalf("controller = (%d,%d)", e, id)
	}
}

func TestLeaderEpochNeverGoesBack(t *testing.T) {
	f := NewFSM()
	f.ApplyCommand(&Command{Type: CmdCreateTopic, Topic: topic()})
	ok := PartitionState{Partition: 0, Replicas: []int32{0, 1, 2}, Leader: 1, LeaderEpoch: 1, ISR: []int32{1, 2}}
	if err := f.ApplyCommand(&Command{Type: CmdSetPartition, Partition: &SetPartition{Topic: "orders", State: ok}}); err != nil {
		t.Fatal(err)
	}
	stale := ok
	stale.LeaderEpoch = 0
	if err := f.ApplyCommand(&Command{Type: CmdSetPartition, Partition: &SetPartition{Topic: "orders", State: stale}}); err != ErrLeaderEpochRegressed {
		t.Fatalf("want regression error, got %v", err)
	}
}

func TestOwnerGenNeverGoesBack(t *testing.T) {
	f := NewFSM()
	g := &GroupState{ID: "g", Generation: 2, Members: map[string]GroupMember{},
		Owners: map[string]Ownership{TPKey("orders", 0): {MemberID: "a", OwnerGen: 3}}}
	if err := f.ApplyCommand(&Command{Type: CmdPutGroup, Group: g}); err != nil {
		t.Fatal(err)
	}
	bad := g.Clone()
	bad.Generation = 3
	bad.Owners[TPKey("orders", 0)] = Ownership{MemberID: "b", OwnerGen: 2}
	if err := f.ApplyCommand(&Command{Type: CmdPutGroup, Group: bad}); err != ErrOwnerGenRegressed {
		t.Fatalf("want ownerGen regression error, got %v", err)
	}
	dropped := g.Clone()
	dropped.Generation = 3
	delete(dropped.Owners, TPKey("orders", 0))
	if err := f.ApplyCommand(&Command{Type: CmdPutGroup, Group: dropped}); err != ErrOwnerGenRegressed {
		t.Fatalf("dropping an ownerGen must be rejected, got %v", err)
	}
}

type memSink struct {
	bytes.Buffer
}

func (m *memSink) ID() string    { return "mem" }
func (m *memSink) Cancel() error { return nil }
func (m *memSink) Close() error  { return nil }

func TestSnapshotRestore(t *testing.T) {
	f := NewFSM()
	f.ApplyCommand(&Command{Type: CmdControllerElected, Controller: &ControllerElected{Epoch: 7, ControllerID: 2}})
	f.ApplyCommand(&Command{Type: CmdRegisterBroker, Broker: &BrokerInfo{ID: 2, Addr: "b2:9092"}})
	f.ApplyCommand(&Command{Type: CmdCreateTopic, Topic: topic()})
	f.ApplyCommand(&Command{Type: CmdPutGroup, Group: &GroupState{ID: "g", Generation: 4,
		Owners: map[string]Ownership{TPKey("orders", 0): {MemberID: "a", OwnerGen: 9}}}})

	snap, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &memSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}
	g := NewFSM()
	if err := g.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if e, id := g.Controller(); e != 7 || id != 2 {
		t.Fatalf("controller after restore = (%d,%d)", e, id)
	}
	gs, ok := g.Group("g")
	if !ok || gs.Owners[TPKey("orders", 0)].OwnerGen != 9 {
		t.Fatalf("ownerGen not restored: %+v", gs)
	}
	if _, ok := g.Broker(2); !ok {
		t.Fatal("broker not restored")
	}
}

func TestApplyThroughRaftLog(t *testing.T) {
	f := NewFSM()
	data := []byte(`{"type":"register_broker","broker":{"id":1,"addr":"x:1"}}`)
	if resp := f.Apply(&raft.Log{Type: raft.LogCommand, Data: data}); resp != nil {
		t.Fatalf("apply returned %v", resp)
	}
	if b, ok := f.Broker(1); !ok || b.Addr != "x:1" {
		t.Fatal("broker not applied")
	}
}

func TestParseTPKey(t *testing.T) {
	topic, p, err := ParseTPKey(TPKey("a/b", 12))
	if err != nil || topic != "a/b" || p != 12 {
		t.Fatalf("got %q %d %v", topic, p, err)
	}
}
