package verify

import "testing"

func TestVerifyCountsDuplicatesAndGaps(t *testing.T) {
	produced := []Produced{{0, 0, "k", "a"}, {0, 1, "k", "b"}, {0, 2, "k", "c"}}
	consumed := []Consumed{
		{Partition: 0, Offset: 0, Value: "a"},
		{Partition: 0, Offset: 1, Value: "b"},
		{Partition: 0, Offset: 1, Value: "b"}, // redelivered after a crash
	}
	r := Verify(produced, consumed, nil)
	if r.Duplicates != 1 || r.DuplicatedRecs != 1 {
		t.Fatalf("duplicates = %d/%d, want 1/1", r.Duplicates, r.DuplicatedRecs)
	}
	if r.Gaps != 1 || r.GapSample[0] != "p0@2" {
		t.Fatalf("gaps = %d %v, want p0@2", r.Gaps, r.GapSample)
	}
	if r.OK {
		t.Fatal("report should not be OK with a gap")
	}
}

func TestVerifyCommittedOffsetsMustBeProcessed(t *testing.T) {
	consumed := []Consumed{{Partition: 1, Offset: 0}, {Partition: 1, Offset: 2}}
	r := Verify(nil, consumed, map[int32]int64{1: 3})
	if r.Gaps != 1 || r.GapSample[0] != "p1@1" {
		t.Fatalf("gaps = %d %v, want p1@1", r.Gaps, r.GapSample)
	}
}

func TestCheckLogFindsLostRecords(t *testing.T) {
	produced := []Produced{{0, 0, "k", "a"}, {0, 1, "k", "b"}}
	r := Verify(produced, []Consumed{{Partition: 0, Offset: 0, Value: "a"}, {Partition: 0, Offset: 1, Value: "b"}}, nil)
	CheckLog(produced, map[PO]string{{0, 0}: "a"}, &r)
	if r.LostAcked != 1 || r.OK {
		t.Fatalf("lost = %d ok=%v, want 1 lost", r.LostAcked, r.OK)
	}
}
