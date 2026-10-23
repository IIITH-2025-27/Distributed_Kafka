// Package metadata holds the cluster and consumer-group state that the
// controller quorum replicates through Raft (FR-32, FR-33).
package metadata

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// OffsetsTopic is the internal topic that stores committed offsets (FR-18).
const OffsetsTopic = "__consumer_offsets"

// BrokerInfo is a registered broker.
type BrokerInfo struct {
	ID       int32  `json:"id"`
	Addr     string `json:"addr"`
	RaftAddr string `json:"raft_addr"`
}

// PartitionState is the controller's view of one partition.
type PartitionState struct {
	Partition   int32   `json:"partition"`
	Replicas    []int32 `json:"replicas"`
	Leader      int32   `json:"leader"` // -1 when offline
	LeaderEpoch int32   `json:"leader_epoch"`
	ISR         []int32 `json:"isr"`
}

// TopicState is a topic and its partitions.
type TopicState struct {
	Name       string           `json:"name"`
	Partitions []PartitionState `json:"partitions"`
}

// GroupMember is the durable part of a consumer group member.
type GroupMember struct {
	Topics           []string `json:"topics"`
	SessionTimeoutMs int64    `json:"session_timeout_ms"`
}

// Ownership records who owns a partition and the partition's ownership
// generation. OwnerGen is kept even when the partition is unowned so it never
// goes backwards (FR-14, FR-36).
type Ownership struct {
	MemberID string `json:"member_id"`
	OwnerGen int64  `json:"owner_gen"`
}

// GroupState is the durable state of a consumer group.
type GroupState struct {
	ID         string                 `json:"id"`
	Generation int32                  `json:"generation"`
	Assignor   string                 `json:"assignor"`
	Members    map[string]GroupMember `json:"members"`
	Owners     map[string]Ownership   `json:"owners"` // key: TPKey(topic, partition)
}

// State is the full replicated metadata.
type State struct {
	ControllerEpoch uint64                 `json:"controller_epoch"`
	ControllerID    int32                  `json:"controller_id"`
	Brokers         map[int32]BrokerInfo   `json:"brokers"`
	Topics          map[string]*TopicState `json:"topics"`
	Groups          map[string]*GroupState `json:"groups"`
}

// NewState returns an empty state.
func NewState() *State {
	return &State{
		ControllerID: -1,
		Brokers:      map[int32]BrokerInfo{},
		Topics:       map[string]*TopicState{},
		Groups:       map[string]*GroupState{},
	}
}

// TPKey builds the map key for a topic partition.
func TPKey(topic string, partition int32) string {
	return topic + "/" + strconv.Itoa(int(partition))
}

// ParseTPKey splits a key built by TPKey.
func ParseTPKey(key string) (string, int32, error) {
	i := strings.LastIndexByte(key, '/')
	if i <= 0 {
		return "", 0, fmt.Errorf("bad partition key %q", key)
	}
	p, err := strconv.Atoi(key[i+1:])
	if err != nil {
		return "", 0, fmt.Errorf("bad partition key %q", key)
	}
	return key[:i], int32(p), nil
}

// ---------------------------------------------------------------- copies

func cloneInt32s(s []int32) []int32 {
	if s == nil {
		return nil
	}
	out := make([]int32, len(s))
	copy(out, s)
	return out
}

// Clone returns a deep copy.
func (p PartitionState) Clone() PartitionState {
	p.Replicas = cloneInt32s(p.Replicas)
	p.ISR = cloneInt32s(p.ISR)
	return p
}

// Clone returns a deep copy.
func (t *TopicState) Clone() *TopicState {
	out := &TopicState{Name: t.Name, Partitions: make([]PartitionState, len(t.Partitions))}
	for i, p := range t.Partitions {
		out.Partitions[i] = p.Clone()
	}
	return out
}

// Clone returns a deep copy.
func (g *GroupState) Clone() *GroupState {
	out := &GroupState{
		ID: g.ID, Generation: g.Generation, Assignor: g.Assignor,
		Members: make(map[string]GroupMember, len(g.Members)),
		Owners:  make(map[string]Ownership, len(g.Owners)),
	}
	for k, m := range g.Members {
		m.Topics = append([]string(nil), m.Topics...)
		out.Members[k] = m
	}
	for k, o := range g.Owners {
		out.Owners[k] = o
	}
	return out
}

// Clone returns a deep copy.
func (s *State) Clone() *State {
	out := NewState()
	out.ControllerEpoch = s.ControllerEpoch
	out.ControllerID = s.ControllerID
	for k, b := range s.Brokers {
		out.Brokers[k] = b
	}
	for k, t := range s.Topics {
		out.Topics[k] = t.Clone()
	}
	for k, g := range s.Groups {
		out.Groups[k] = g.Clone()
	}
	return out
}

// Contains reports whether id is in ids.
func Contains(ids []int32, id int32) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// Remove returns ids without id.
func Remove(ids []int32, id int32) []int32 {
	out := make([]int32, 0, len(ids))
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

// SortedBrokerIDs returns broker IDs in ascending order.
func SortedBrokerIDs(m map[int32]BrokerInfo) []int32 {
	ids := make([]int32, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
