// Package assignor computes which group member owns each partition (FR-13).
// Every strategy gives each partition exactly one owner (FR-15).
package assignor

import (
	"fmt"
	"sort"
)

// TopicPartition identifies a partition.
type TopicPartition struct {
	Topic     string
	Partition int32
}

// Member is a group member and its subscription.
type Member struct {
	ID     string
	Topics []string
}

func (m Member) subscribes(topic string) bool {
	for _, t := range m.Topics {
		if t == topic {
			return true
		}
	}
	return false
}

// Assign runs the named strategy. partitions maps topic -> partition count.
// previous is the old assignment, used by the sticky strategy.
func Assign(strategy string, members []Member, partitions map[string]int32, previous map[TopicPartition]string) (map[TopicPartition]string, error) {
	members = sortedMembers(members)
	switch strategy {
	case "range":
		return Range(members, partitions), nil
	case "roundrobin", "round-robin":
		return RoundRobin(members, partitions), nil
	case "sticky", "":
		return Sticky(members, partitions, previous), nil
	default:
		return nil, fmt.Errorf("unknown assignor %q", strategy)
	}
}

func sortedMembers(ms []Member) []Member {
	out := append([]Member(nil), ms...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func sortedTopics(partitions map[string]int32) []string {
	ts := make([]string, 0, len(partitions))
	for t := range partitions {
		ts = append(ts, t)
	}
	sort.Strings(ts)
	return ts
}

// subscribedPartitions lists, in order, every partition some member wants.
func subscribedPartitions(members []Member, partitions map[string]int32) []TopicPartition {
	var out []TopicPartition
	for _, t := range sortedTopics(partitions) {
		wanted := false
		for _, m := range members {
			if m.subscribes(t) {
				wanted = true
				break
			}
		}
		if !wanted {
			continue
		}
		for p := int32(0); p < partitions[t]; p++ {
			out = append(out, TopicPartition{t, p})
		}
	}
	return out
}

// Range gives each member a contiguous block of every topic's partitions.
func Range(members []Member, partitions map[string]int32) map[TopicPartition]string {
	out := map[TopicPartition]string{}
	for _, t := range sortedTopics(partitions) {
		var subs []Member
		for _, m := range members {
			if m.subscribes(t) {
				subs = append(subs, m)
			}
		}
		if len(subs) == 0 {
			continue
		}
		n := int(partitions[t])
		per, extra := n/len(subs), n%len(subs)
		p := 0
		for i, m := range subs {
			c := per
			if i < extra {
				c++
			}
			for j := 0; j < c; j++ {
				out[TopicPartition{t, int32(p)}] = m.ID
				p++
			}
		}
	}
	return out
}

// RoundRobin deals partitions out one at a time across members.
func RoundRobin(members []Member, partitions map[string]int32) map[TopicPartition]string {
	out := map[TopicPartition]string{}
	if len(members) == 0 {
		return out
	}
	next := 0
	for _, tp := range subscribedPartitions(members, partitions) {
		for tries := 0; tries < len(members); tries++ {
			m := members[next%len(members)]
			next++
			if m.subscribes(tp.Topic) {
				out[tp] = m.ID
				break
			}
		}
	}
	return out
}

// Sticky keeps partitions with their previous owner where that keeps the
// assignment balanced, and moves as few partitions as possible.
func Sticky(members []Member, partitions map[string]int32, previous map[TopicPartition]string) map[TopicPartition]string {
	out := map[TopicPartition]string{}
	if len(members) == 0 {
		return out
	}
	all := subscribedPartitions(members, partitions)
	byID := map[string]Member{}
	counts := map[string]int{}
	for _, m := range members {
		byID[m.ID] = m
		counts[m.ID] = 0
	}
	maxPer := (len(all) + len(members) - 1) / len(members)

	// 1. Keep previous owners, up to the balanced maximum.
	for _, tp := range all {
		prev, ok := previous[tp]
		if !ok {
			continue
		}
		m, isMember := byID[prev]
		if !isMember || !m.subscribes(tp.Topic) || counts[prev] >= maxPer {
			continue
		}
		out[tp] = prev
		counts[prev]++
	}
	// 2. Give the rest to the least-loaded subscribed member.
	for _, tp := range all {
		if _, ok := out[tp]; ok {
			continue
		}
		best := ""
		for _, m := range members {
			if !m.subscribes(tp.Topic) {
				continue
			}
			if best == "" || counts[m.ID] < counts[best] {
				best = m.ID
			}
		}
		if best != "" {
			out[tp] = best
			counts[best]++
		}
	}
	// 3. Even out: move one partition at a time from the most- to the
	// least-loaded member while they differ by more than one.
	for iter := 0; iter < len(all); iter++ {
		maxID, minID := "", ""
		for _, m := range members {
			if maxID == "" || counts[m.ID] > counts[maxID] {
				maxID = m.ID
			}
			if minID == "" || counts[m.ID] < counts[minID] {
				minID = m.ID
			}
		}
		if counts[maxID]-counts[minID] <= 1 {
			break
		}
		moved := false
		for i := len(all) - 1; i >= 0; i-- {
			tp := all[i]
			if out[tp] == maxID && byID[minID].subscribes(tp.Topic) {
				out[tp] = minID
				counts[maxID]--
				counts[minID]++
				moved = true
				break
			}
		}
		if !moved {
			break
		}
	}
	return out
}
