package metadata

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/hashicorp/raft"
)

// CommandType names a metadata log entry.
type CommandType string

const (
	CmdControllerElected CommandType = "controller_elected"
	CmdRegisterBroker    CommandType = "register_broker"
	CmdCreateTopic       CommandType = "create_topic"
	CmdSetPartition      CommandType = "set_partition"
	CmdPutGroup          CommandType = "put_group"
)

// ControllerElected is the first entry a new controller writes. Its epoch is
// the Raft term, so it is unique and increasing (FR-34).
type ControllerElected struct {
	Epoch        uint64 `json:"epoch"`
	ControllerID int32  `json:"controller_id"`
}

// SetPartition replaces one partition's state.
type SetPartition struct {
	Topic string         `json:"topic"`
	State PartitionState `json:"state"`
}

// Command is one entry in the Raft metadata log.
type Command struct {
	Type       CommandType        `json:"type"`
	Controller *ControllerElected `json:"controller,omitempty"`
	Broker     *BrokerInfo        `json:"broker,omitempty"`
	Topic      *TopicState        `json:"topic,omitempty"`
	Partition  *SetPartition      `json:"partition,omitempty"`
	Group      *GroupState        `json:"group,omitempty"`
}

// Errors returned by Apply when a command would break an invariant.
var (
	ErrStaleControllerEpoch = errors.New("metadata: stale controller epoch")
	ErrTopicExists          = errors.New("metadata: topic already exists")
	ErrUnknownTopic         = errors.New("metadata: unknown topic")
	ErrLeaderEpochRegressed = errors.New("metadata: leader epoch went backwards")
	ErrGenerationRegressed  = errors.New("metadata: group generation went backwards")
	ErrOwnerGenRegressed    = errors.New("metadata: ownerGen went backwards")
)

// FSM is the Raft state machine for cluster and group metadata. Every broker
// runs one, so every broker has an up-to-date copy of the metadata.
type FSM struct {
	mu    sync.RWMutex
	state *State

	subMu sync.Mutex
	subs  []chan struct{}
}

// NewFSM returns an FSM with empty state.
func NewFSM() *FSM { return &FSM{state: NewState()} }

// Apply implements raft.FSM.
func (f *FSM) Apply(l *raft.Log) interface{} {
	if l.Type != raft.LogCommand {
		return nil
	}
	var cmd Command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return fmt.Errorf("metadata: decode command: %w", err)
	}
	if err := f.ApplyCommand(&cmd); err != nil {
		return err
	}
	return nil
}

// ApplyCommand applies cmd directly. Raft calls it through Apply; tests call
// it without Raft.
func (f *FSM) ApplyCommand(cmd *Command) error {
	f.mu.Lock()
	err := f.apply(cmd)
	f.mu.Unlock()
	if err == nil {
		f.notify()
	}
	return err
}

func (f *FSM) apply(cmd *Command) error {
	s := f.state
	switch cmd.Type {
	case CmdControllerElected:
		c := cmd.Controller
		if c == nil {
			return errors.New("metadata: missing controller")
		}
		if c.Epoch < s.ControllerEpoch {
			return ErrStaleControllerEpoch
		}
		s.ControllerEpoch = c.Epoch
		s.ControllerID = c.ControllerID

	case CmdRegisterBroker:
		if cmd.Broker == nil {
			return errors.New("metadata: missing broker")
		}
		s.Brokers[cmd.Broker.ID] = *cmd.Broker

	case CmdCreateTopic:
		if cmd.Topic == nil {
			return errors.New("metadata: missing topic")
		}
		if _, ok := s.Topics[cmd.Topic.Name]; ok {
			return ErrTopicExists
		}
		s.Topics[cmd.Topic.Name] = cmd.Topic.Clone()

	case CmdSetPartition:
		sp := cmd.Partition
		if sp == nil {
			return errors.New("metadata: missing partition")
		}
		t, ok := s.Topics[sp.Topic]
		if !ok || sp.State.Partition < 0 || int(sp.State.Partition) >= len(t.Partitions) {
			return ErrUnknownTopic
		}
		old := t.Partitions[sp.State.Partition]
		if sp.State.LeaderEpoch < old.LeaderEpoch {
			return ErrLeaderEpochRegressed
		}
		t.Partitions[sp.State.Partition] = sp.State.Clone()

	case CmdPutGroup:
		g := cmd.Group
		if g == nil {
			return errors.New("metadata: missing group")
		}
		if old, ok := s.Groups[g.ID]; ok {
			if g.Generation < old.Generation {
				return ErrGenerationRegressed
			}
			for k, o := range old.Owners {
				n, ok := g.Owners[k]
				if !ok || n.OwnerGen < o.OwnerGen {
					return ErrOwnerGenRegressed
				}
			}
		}
		s.Groups[g.ID] = g.Clone()

	default:
		return fmt.Errorf("metadata: unknown command %q", cmd.Type)
	}
	return nil
}

// Snapshot implements raft.FSM.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	data, err := json.Marshal(f.state)
	if err != nil {
		return nil, err
	}
	return &snapshot{data: data}, nil
}

// Restore implements raft.FSM.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	st := NewState()
	if err := json.NewDecoder(rc).Decode(st); err != nil {
		return err
	}
	if st.Brokers == nil {
		st.Brokers = map[int32]BrokerInfo{}
	}
	if st.Topics == nil {
		st.Topics = map[string]*TopicState{}
	}
	if st.Groups == nil {
		st.Groups = map[string]*GroupState{}
	}
	f.mu.Lock()
	f.state = st
	f.mu.Unlock()
	f.notify()
	return nil
}

type snapshot struct{ data []byte }

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) Release() {}

// ---------------------------------------------------------------- change notification

// Subscribe returns a channel that receives a signal after every change. The
// channel has a buffer of one, so a slow reader sees one pending signal.
func (f *FSM) Subscribe() <-chan struct{} {
	ch := make(chan struct{}, 1)
	f.subMu.Lock()
	f.subs = append(f.subs, ch)
	f.subMu.Unlock()
	return ch
}

func (f *FSM) notify() {
	f.subMu.Lock()
	defer f.subMu.Unlock()
	for _, ch := range f.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// ---------------------------------------------------------------- read accessors

// Controller returns the current controller epoch and ID.
func (f *FSM) Controller() (uint64, int32) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.state.ControllerEpoch, f.state.ControllerID
}

// Broker returns a registered broker.
func (f *FSM) Broker(id int32) (BrokerInfo, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	b, ok := f.state.Brokers[id]
	return b, ok
}

// Brokers returns all registered brokers sorted by ID.
func (f *FSM) Brokers() []BrokerInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]BrokerInfo, 0, len(f.state.Brokers))
	for _, id := range SortedBrokerIDs(f.state.Brokers) {
		out = append(out, f.state.Brokers[id])
	}
	return out
}

// Topic returns a copy of one topic.
func (f *FSM) Topic(name string) (*TopicState, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	t, ok := f.state.Topics[name]
	if !ok {
		return nil, false
	}
	return t.Clone(), true
}

// Topics returns copies of all topics sorted by name.
func (f *FSM) Topics() []*TopicState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]*TopicState, 0, len(f.state.Topics))
	for _, t := range f.state.Topics {
		out = append(out, t.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Partition returns a copy of one partition's state.
func (f *FSM) Partition(topic string, partition int32) (PartitionState, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	t, ok := f.state.Topics[topic]
	if !ok || partition < 0 || int(partition) >= len(t.Partitions) {
		return PartitionState{}, false
	}
	return t.Partitions[partition].Clone(), true
}

// PartitionCount returns the number of partitions of a topic (0 if unknown).
func (f *FSM) PartitionCount(topic string) int32 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if t, ok := f.state.Topics[topic]; ok {
		return int32(len(t.Partitions))
	}
	return 0
}

// Group returns a copy of one group's durable state.
func (f *FSM) Group(id string) (*GroupState, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	g, ok := f.state.Groups[id]
	if !ok {
		return nil, false
	}
	return g.Clone(), true
}

// Groups returns copies of all groups.
func (f *FSM) Groups() []*GroupState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]*GroupState, 0, len(f.state.Groups))
	for _, g := range f.state.Groups {
		out = append(out, g.Clone())
	}
	return out
}

// State returns a deep copy of the full state.
func (f *FSM) State() *State {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.state.Clone()
}
