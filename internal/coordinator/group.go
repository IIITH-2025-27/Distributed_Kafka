package coordinator

import (
	"crypto/rand"
	"encoding/hex"
	"sort"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/assignor"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

type groupPhase int

const (
	phaseEmpty groupPhase = iota
	phaseStable
	phasePreparing
)

func (p groupPhase) String() string {
	switch p {
	case phaseStable:
		return "Stable"
	case phasePreparing:
		return "PreparingRebalance"
	}
	return "Empty"
}

// member is the volatile, coordinator-local part of a group member.
type member struct {
	topics         []string
	sessionTimeout time.Duration
	lastHeartbeat  time.Time
}

// group is a consumer group as seen by the active coordinator. The durable
// part (gs) lives in the Raft metadata log; everything else is rebuilt after a
// coordinator failover.
type group struct {
	id    string
	phase groupPhase
	gs    *metadata.GroupState

	live   map[string]*member
	joined map[string]bool
	round  chan struct{} // closed when the current rebalance completes

	rebalanceStart time.Time
	deadline       time.Time
	waitForJoins   bool // batch new joins for rebalance.delay
	detectedAt     time.Time
	reason         string

	lastDetected  time.Time
	lastCompleted time.Time
	lastReason    string
}

func newGroup(id string) *group {
	round := make(chan struct{})
	close(round)
	return &group{
		id: id, phase: phaseEmpty,
		gs:   &metadata.GroupState{ID: id, Members: map[string]metadata.GroupMember{}, Owners: map[string]metadata.Ownership{}},
		live: map[string]*member{}, joined: map[string]bool{}, round: round,
	}
}

// restoreGroup rebuilds a group from the metadata log after a failover. Every
// member gets a fresh session-timeout grace period (FR-40).
func restoreGroup(gs *metadata.GroupState, defaultSession time.Duration, now time.Time) *group {
	g := newGroup(gs.ID)
	g.gs = gs.Clone()
	for id, m := range gs.Members {
		st := time.Duration(m.SessionTimeoutMs) * time.Millisecond
		if st <= 0 {
			st = defaultSession
		}
		g.live[id] = &member{topics: append([]string(nil), m.Topics...), sessionTimeout: st, lastHeartbeat: now}
	}
	if len(g.live) > 0 {
		g.phase = phaseStable
	}
	return g
}

func newMemberID() string {
	b := make([]byte, 6)
	rand.Read(b)
	return "member-" + hex.EncodeToString(b)
}

func sameTopics(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x := append([]string(nil), a...)
	y := append([]string(nil), b...)
	sort.Strings(x)
	sort.Strings(y)
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

// trigger starts a rebalance if one is not already running (FR-13).
func (g *group) trigger(reason string, now time.Time, rebalanceTimeout time.Duration, batchJoins bool) {
	if g.phase == phasePreparing {
		if batchJoins {
			g.waitForJoins = true
		}
		return
	}
	g.phase = phasePreparing
	g.joined = map[string]bool{}
	g.round = make(chan struct{})
	g.rebalanceStart = now
	g.deadline = now.Add(rebalanceTimeout)
	g.waitForJoins = batchJoins
	g.detectedAt = now
	g.reason = reason
}

func (g *group) allJoined() bool {
	for id := range g.live {
		if !g.joined[id] {
			return false
		}
	}
	return true
}

// expire removes members whose session timed out. Members that already
// rejoined the current round are waiting on the coordinator and are exempt.
func (g *group) expire(now time.Time) []string {
	var gone []string
	for id, m := range g.live {
		if g.phase == phasePreparing && g.joined[id] {
			continue
		}
		if now.Sub(m.lastHeartbeat) > m.sessionTimeout {
			gone = append(gone, id)
		}
	}
	for _, id := range gone {
		delete(g.live, id)
		delete(g.joined, id)
	}
	return gone
}

// readyToComplete reports whether the running rebalance can finish.
func (g *group) readyToComplete(now time.Time, delay time.Duration) bool {
	if g.phase != phasePreparing {
		return false
	}
	if g.waitForJoins && now.Before(g.rebalanceStart.Add(delay)) {
		return false
	}
	return g.allJoined() || now.After(g.deadline)
}

// nextState computes the group state for the new generation: a fresh
// assignment, with ownerGen bumped for every partition whose owner changed
// (FR-14).
func (g *group) nextState(strategy string, partitions map[string]int32) (*metadata.GroupState, error) {
	ids := make([]string, 0, len(g.live))
	for id := range g.live {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	members := make([]assignor.Member, 0, len(ids))
	for _, id := range ids {
		members = append(members, assignor.Member{ID: id, Topics: g.live[id].topics})
	}
	prev := map[assignor.TopicPartition]string{}
	for k, o := range g.gs.Owners {
		if o.MemberID == "" {
			continue
		}
		if t, p, err := metadata.ParseTPKey(k); err == nil {
			prev[assignor.TopicPartition{Topic: t, Partition: p}] = o.MemberID
		}
	}
	assignment, err := assignor.Assign(strategy, members, partitions, prev)
	if err != nil {
		return nil, err
	}

	next := g.gs.Clone()
	next.ID = g.id
	next.Generation = g.gs.Generation + 1
	next.Assignor = strategy
	next.Members = map[string]metadata.GroupMember{}
	for _, id := range ids {
		m := g.live[id]
		next.Members[id] = metadata.GroupMember{
			Topics: append([]string(nil), m.topics...), SessionTimeoutMs: m.sessionTimeout.Milliseconds(),
		}
	}
	assigned := map[string]string{}
	for tp, mid := range assignment {
		assigned[metadata.TPKey(tp.Topic, tp.Partition)] = mid
	}
	for k, o := range next.Owners {
		if _, ok := assigned[k]; !ok && o.MemberID != "" {
			next.Owners[k] = metadata.Ownership{MemberID: "", OwnerGen: o.OwnerGen + 1}
		}
	}
	for k, mid := range assigned {
		o := next.Owners[k]
		if o.MemberID != mid {
			o = metadata.Ownership{MemberID: mid, OwnerGen: o.OwnerGen + 1}
		}
		next.Owners[k] = o
	}
	return next, nil
}

// assignmentFor lists a member's partitions with their ownerGen.
func (g *group) assignmentFor(memberID string) []*pb.PartitionAssignment {
	var out []*pb.PartitionAssignment
	keys := make([]string, 0, len(g.gs.Owners))
	for k := range g.gs.Owners {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		o := g.gs.Owners[k]
		if o.MemberID != memberID {
			continue
		}
		t, p, err := metadata.ParseTPKey(k)
		if err != nil {
			continue
		}
		out = append(out, &pb.PartitionAssignment{Topic: t, Partition: p, OwnerGen: o.OwnerGen})
	}
	return out
}

// checkCommit is the fencing rule (FR-17): a commit is accepted only from a
// live member that owns the partition with the current ownerGen.
func checkCommit(g *group, memberID, key string, ownerGen int64) bool {
	if _, ok := g.live[memberID]; !ok {
		return false
	}
	o, ok := g.gs.Owners[key]
	return ok && o.MemberID == memberID && o.OwnerGen == ownerGen
}
