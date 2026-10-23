package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func recs(n int, prefix string) []Record {
	out := make([]Record, n)
	for i := range out {
		out[i] = Record{Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte(fmt.Sprintf("%s-%d", prefix, i))}
	}
	return out
}

func mustOpen(t *testing.T, dir string, opts Options) *Log {
	t.Helper()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestAppendAndRead(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{})
	defer l.Close()
	base, err := l.Append(recs(10, "a"), 0)
	if err != nil || base != 0 {
		t.Fatalf("append: base=%d err=%v", base, err)
	}
	base, _ = l.Append(recs(5, "b"), 0)
	if base != 10 || l.LogEndOffset() != 15 {
		t.Fatalf("base=%d leo=%d", base, l.LogEndOffset())
	}
	got, err := l.Read(8, 1<<20, -1)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 7 || got[0].Offset != 8 || string(got[2].Value) != "b-0" {
		t.Fatalf("unexpected read: %d records, first=%d", len(got), got[0].Offset)
	}
	if got, _ := l.Read(0, 1<<20, 3); len(got) != 3 {
		t.Fatalf("maxOffset not honoured: %d", len(got))
	}
	if _, err := l.Read(16, 1<<20, -1); err != ErrOffsetOutOfRange {
		t.Fatalf("want out of range, got %v", err)
	}
}

func TestSegmentRollAndReopen(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{SegmentBytes: 1024})
	for i := 0; i < 20; i++ {
		if _, err := l.Append(recs(10, fmt.Sprintf("r%d", i)), 1); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.segments) < 3 {
		t.Fatalf("expected several segments, got %d", len(l.segments))
	}
	l.Close()
	l = mustOpen(t, dir, Options{SegmentBytes: 1024})
	defer l.Close()
	if l.LogEndOffset() != 200 {
		t.Fatalf("leo after reopen = %d", l.LogEndOffset())
	}
	all, err := l.Read(0, 1<<30, -1)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range all {
		if r.Offset != int64(i) {
			t.Fatalf("offset %d at position %d", r.Offset, i)
		}
	}
	if len(all) != 200 {
		t.Fatalf("read %d records", len(all))
	}
}

func TestTornTailIsTruncatedOnRecovery(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{})
	l.Append(recs(5, "x"), 0)
	l.Close()

	// Simulate a crash in the middle of a write: append half a frame.
	path := segmentPath(dir, 0, logSuffix)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	frame := appendFrame(nil, &Record{Offset: 5, Value: []byte("partial")})
	f.Write(frame[:len(frame)/2])
	f.Close()

	l = mustOpen(t, dir, Options{})
	defer l.Close()
	if l.LogEndOffset() != 5 {
		t.Fatalf("leo = %d, want 5 after truncating torn tail", l.LogEndOffset())
	}
	if _, err := l.Append(recs(1, "y"), 0); err != nil {
		t.Fatal(err)
	}
	got, _ := l.Read(5, 1<<20, -1)
	if len(got) != 1 || string(got[0].Value) != "y-0" {
		t.Fatalf("append after recovery broken: %+v", got)
	}
}

func TestCorruptRecordIsTruncated(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{})
	l.Append(recs(3, "x"), 0)
	l.Close()
	path := segmentPath(dir, 0, logSuffix)
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xFF // flip a bit in the last record
	os.WriteFile(path, data, 0o644)
	l = mustOpen(t, dir, Options{})
	defer l.Close()
	if l.LogEndOffset() != 2 {
		t.Fatalf("leo = %d, want 2 (corrupt record dropped)", l.LogEndOffset())
	}
}

func TestTruncateAndEpochs(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{SegmentBytes: 512})
	defer l.Close()
	l.Append(recs(10, "e1"), 1) // 0..9
	l.Append(recs(10, "e3"), 3) // 10..19
	if e, end := l.EndOffsetForEpoch(1); e != 1 || end != 10 {
		t.Fatalf("epoch 1 -> (%d,%d)", e, end)
	}
	if e, end := l.EndOffsetForEpoch(2); e != 1 || end != 10 {
		t.Fatalf("epoch 2 -> (%d,%d), want largest epoch <= 2", e, end)
	}
	if e, end := l.EndOffsetForEpoch(3); e != 3 || end != 20 {
		t.Fatalf("epoch 3 -> (%d,%d)", e, end)
	}
	if err := l.Truncate(12); err != nil {
		t.Fatal(err)
	}
	if l.LogEndOffset() != 12 || l.LatestEpoch() != 3 {
		t.Fatalf("leo=%d epoch=%d", l.LogEndOffset(), l.LatestEpoch())
	}
	l.Truncate(10)
	if l.LatestEpoch() != 1 {
		t.Fatalf("epoch after truncating epoch 3 = %d", l.LatestEpoch())
	}
	if err := l.AppendReplica([]Record{{Offset: 10, LeaderEpoch: 4, Value: []byte("z")}}); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendReplica([]Record{{Offset: 13, LeaderEpoch: 4}}); err != ErrNonSequential {
		t.Fatalf("want ErrNonSequential, got %v", err)
	}
}

func TestRetentionBySize(t *testing.T) {
	l := mustOpen(t, t.TempDir(), Options{SegmentBytes: 512, RetentionBytes: 1024})
	defer l.Close()
	for i := 0; i < 30; i++ {
		l.Append(recs(5, "r"), 0)
	}
	n, err := l.ApplyRetention(time.Now())
	if err != nil || n == 0 {
		t.Fatalf("retention removed %d segments, err %v", n, err)
	}
	if l.LogStartOffset() == 0 {
		t.Fatal("log start offset did not move")
	}
	if _, err := l.Read(0, 100, -1); err != ErrOffsetOutOfRange {
		t.Fatalf("reading deleted data: %v", err)
	}
}

func TestIndexMissingIsRebuilt(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir, Options{})
	for i := 0; i < 50; i++ {
		l.Append(recs(20, "x"), 0)
	}
	l.Close()
	os.Remove(filepath.Join(dir, fmt.Sprintf("%020d%s", 0, indexSuffix)))
	l = mustOpen(t, dir, Options{})
	defer l.Close()
	got, err := l.Read(777, 1<<20, 778)
	if err != nil || len(got) != 1 || got[0].Offset != 777 {
		t.Fatalf("read after index rebuild: %v %+v", err, got)
	}
}
