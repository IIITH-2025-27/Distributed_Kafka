package assignor

import (
	"fmt"
	"testing"
)

func members(n int, topics ...string) []Member {
	var ms []Member
	for i := 0; i < n; i++ {
		ms = append(ms, Member{ID: fmt.Sprintf("m%d", i), Topics: topics})
	}
	return ms
}

func counts(a map[TopicPartition]string) map[string]int {
	c := map[string]int{}
	for _, m := range a {
		c[m]++
	}
	return c
}

func checkComplete(t *testing.T, a map[TopicPartition]string, topic string, n int32) {
	t.Helper()
	for p := int32(0); p < n; p++ {
		if _, ok := a[TopicPartition{topic, p}]; !ok {
			t.Fatalf("partition %d unassigned", p)
		}
	}
	if len(a) != int(n) {
		t.Fatalf("got %d assignments, want %d", len(a), n)
	}
}

func checkBalanced(t *testing.T, a map[TopicPartition]string, nMembers int) {
	t.Helper()
	c := counts(a)
	lo, hi := 1<<30, 0
	for i := 0; i < nMembers; i++ {
		v := c[fmt.Sprintf("m%d", i)]
		if v < lo {
			lo = v
		}
		if v > hi {
			hi = v
		}
	}
	if hi-lo > 1 {
		t.Fatalf("unbalanced: %v", c)
	}
}

func TestStrategiesCompleteAndBalanced(t *testing.T) {
	parts := map[string]int32{"orders": 6}
	for _, strategy := range []string{"range", "roundrobin", "sticky"} {
		for n := 1; n <= 7; n++ {
			a, err := Assign(strategy, members(n, "orders"), parts, nil)
			if err != nil {
				t.Fatal(err)
			}
			checkComplete(t, a, "orders", 6)
			checkBalanced(t, a, minInt(n, 6))
		}
	}
}

func TestStickyKeepsOwnersWhenMemberJoins(t *testing.T) {
	parts := map[string]int32{"orders": 6}
	before := Sticky(members(2, "orders"), parts, nil)
	after := Sticky(members(3, "orders"), parts, before)
	checkComplete(t, after, "orders", 6)
	checkBalanced(t, after, 3)
	moved := 0
	for tp, m := range after {
		if before[tp] != m {
			moved++
		}
	}
	if moved != 2 {
		t.Fatalf("sticky moved %d partitions, want 2", moved)
	}
}

func TestStickyReassignsOnlyLostPartitions(t *testing.T) {
	parts := map[string]int32{"orders": 6}
	before := Sticky(members(3, "orders"), parts, nil)
	// m2 leaves.
	after := Sticky(members(2, "orders"), parts, before)
	checkComplete(t, after, "orders", 6)
	for tp, m := range before {
		if m != "m2" && after[tp] != m {
			t.Fatalf("partition %v moved from surviving member %s to %s", tp, m, after[tp])
		}
	}
}

func TestUnknownStrategy(t *testing.T) {
	if _, err := Assign("nope", members(1, "t"), map[string]int32{"t": 1}, nil); err == nil {
		t.Fatal("expected error")
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
