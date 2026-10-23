package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Fsync policies.
const (
	FsyncEveryWrite = "every-write"
	FsyncInterval   = "interval"
	FsyncOS         = "os"
)

// Options configures a partition log.
type Options struct {
	SegmentBytes   int64         // roll a new segment after this many bytes
	RetentionBytes int64         // delete old segments beyond this total size (0 = unlimited)
	RetentionTime  time.Duration // delete segments older than this (0 = unlimited)
	FsyncPolicy    string        // every-write | interval | os
}

func (o *Options) withDefaults() Options {
	out := *o
	if out.SegmentBytes <= 0 {
		out.SegmentBytes = 16 << 20
	}
	if out.FsyncPolicy == "" {
		out.FsyncPolicy = FsyncInterval
	}
	return out
}

// Log is an append-only, ordered partition log made of segments (FR-1, FR-3).
// It is safe for concurrent use.
type Log struct {
	dir  string
	opts Options

	mu       sync.RWMutex
	segments []*segment // sorted by baseOffset; last one is active
	epochs   *epochCache
	dirty    bool // unsynced writes (interval policy)
	notify   chan struct{}
	closed   bool
}

// Open opens (or creates) the log stored in dir and recovers it.
func Open(dir string, opts Options) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &Log{dir: dir, opts: opts.withDefaults(), notify: make(chan struct{})}
	bases, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	for _, base := range bases {
		s, err := openSegment(dir, base)
		if err != nil {
			l.closeSegments()
			return nil, fmt.Errorf("open segment %d: %w", base, err)
		}
		l.segments = append(l.segments, s)
	}
	// A segment that is empty and not the last one carries no data; drop it so
	// offsets stay contiguous.
	for len(l.segments) > 1 && l.segments[len(l.segments)-1].size == 0 {
		last := l.segments[len(l.segments)-1]
		if last.baseOffset != l.segments[len(l.segments)-2].nextOffset {
			last.remove()
			l.segments = l.segments[:len(l.segments)-1]
			continue
		}
		break
	}
	if len(l.segments) == 0 {
		s, err := createSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segments = []*segment{s}
	}
	l.epochs, err = loadEpochCache(dir)
	if err != nil {
		l.closeSegments()
		return nil, err
	}
	leo := l.logEndOffsetLocked()
	if len(l.epochs.entries) == 0 && leo > l.logStartOffsetLocked() {
		if err := l.rebuildEpochsLocked(); err != nil {
			l.closeSegments()
			return nil, err
		}
	}
	if l.epochs.truncateFrom(leo) {
		if err := l.epochs.persist(); err != nil {
			l.closeSegments()
			return nil, err
		}
	}
	return l, nil
}

func listSegments(dir string) ([]int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, logSuffix) {
			continue
		}
		base, err := strconv.ParseInt(strings.TrimSuffix(name, logSuffix), 10, 64)
		if err != nil {
			continue
		}
		bases = append(bases, base)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}

func (l *Log) rebuildEpochsLocked() error {
	l.epochs.entries = nil
	for _, s := range l.segments {
		err := s.scan(0, s.size, func(r *Record, _ int64, _ int) bool {
			l.epochs.assign(r.LeaderEpoch, r.Offset)
			return true
		})
		if err != nil {
			return err
		}
	}
	return l.epochs.persist()
}

func (l *Log) active() *segment { return l.segments[len(l.segments)-1] }

func (l *Log) logEndOffsetLocked() int64 { return l.active().nextOffset }

func (l *Log) logStartOffsetLocked() int64 { return l.segments[0].baseOffset }

// LogEndOffset is the offset the next appended record will get (LEO).
func (l *Log) LogEndOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.logEndOffsetLocked()
}

// LogStartOffset is the first offset still stored.
func (l *Log) LogStartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.logStartOffsetLocked()
}

// LatestEpoch is the leader epoch of the last record, or -1.
func (l *Log) LatestEpoch() int32 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.epochs.latest()
}

// EndOffsetForEpoch returns the largest epoch <= epoch and the offset where it
// ends. Used to detect and repair divergent follower logs (FR-10).
func (l *Log) EndOffsetForEpoch(epoch int32) (int32, int64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.epochs.endOffsetFor(epoch, l.logEndOffsetLocked())
}

// Size is the total number of bytes on disk.
func (l *Log) Size() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var n int64
	for _, s := range l.segments {
		n += s.size
	}
	return n
}

// AppendNotify returns a channel that is closed on the next append.
func (l *Log) AppendNotify() <-chan struct{} {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.notify
}

// Append assigns offsets to recs, stamps them with leaderEpoch and writes
// them. It returns the base offset of the batch.
func (l *Log) Append(recs []Record, leaderEpoch int32) (int64, error) {
	if len(recs) == 0 {
		return 0, fmt.Errorf("storage: empty batch")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	base := l.logEndOffsetLocked()
	now := time.Now().UnixMilli()
	out := make([]Record, len(recs))
	for i := range recs {
		out[i] = recs[i]
		out[i].Offset = base + int64(i)
		out[i].LeaderEpoch = leaderEpoch
		if out[i].Timestamp == 0 {
			out[i].Timestamp = now
		}
	}
	if err := l.writeLocked(out); err != nil {
		return 0, err
	}
	return base, nil
}

// AppendReplica writes records copied from the leader. Their offsets must
// continue the log; records the log already has are skipped.
func (l *Log) AppendReplica(recs []Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	leo := l.logEndOffsetLocked()
	i := 0
	for i < len(recs) && recs[i].Offset < leo {
		i++
	}
	recs = recs[i:]
	if len(recs) == 0 {
		return nil
	}
	for j := range recs {
		if recs[j].Offset != leo+int64(j) {
			return ErrNonSequential
		}
	}
	return l.writeLocked(recs)
}

func (l *Log) writeLocked(recs []Record) error {
	if l.closed {
		return fmt.Errorf("storage: log closed")
	}
	if l.active().size >= l.opts.SegmentBytes {
		if err := l.rollLocked(); err != nil {
			return err
		}
	}
	if err := l.active().appendBatch(recs); err != nil {
		return err
	}
	epochChanged := false
	for i := range recs {
		if l.epochs.assign(recs[i].LeaderEpoch, recs[i].Offset) {
			epochChanged = true
		}
	}
	if epochChanged {
		if err := l.epochs.persist(); err != nil {
			return err
		}
	}
	switch l.opts.FsyncPolicy {
	case FsyncEveryWrite:
		if err := l.active().sync(); err != nil {
			return err
		}
	case FsyncInterval:
		l.dirty = true
	}
	close(l.notify)
	l.notify = make(chan struct{})
	return nil
}

func (l *Log) rollLocked() error {
	if err := l.active().sync(); err != nil {
		return err
	}
	s, err := createSegment(l.dir, l.logEndOffsetLocked())
	if err != nil {
		return err
	}
	l.segments = append(l.segments, s)
	return nil
}

// Read returns records starting at offset, up to maxBytes, with offsets below
// maxOffset (maxOffset < 0 means the log end). It returns ErrOffsetOutOfRange
// when offset is outside [LogStartOffset, LogEndOffset] (FR-4).
func (l *Log) Read(offset int64, maxBytes int, maxOffset int64) ([]Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	start, end := l.logStartOffsetLocked(), l.logEndOffsetLocked()
	if offset < start || offset > end {
		return nil, ErrOffsetOutOfRange
	}
	if maxOffset < 0 || maxOffset > end {
		maxOffset = end
	}
	if offset >= maxOffset {
		return nil, nil
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	i := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].baseOffset > offset }) - 1
	if i < 0 {
		i = 0
	}
	var out []Record
	used := 0
	for ; i < len(l.segments); i++ {
		s := l.segments[i]
		if s.size == 0 {
			continue
		}
		var err error
		out, err = s.read(offset, maxOffset, maxBytes, out, &used)
		if err != nil {
			return out, err
		}
		if used >= maxBytes || (len(out) > 0 && out[len(out)-1].Offset+1 >= maxOffset) {
			break
		}
	}
	return out, nil
}

// Truncate removes every record with offset >= offset (follower repair).
func (l *Log) Truncate(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if offset >= l.logEndOffsetLocked() {
		return nil
	}
	if offset < l.logStartOffsetLocked() {
		offset = l.logStartOffsetLocked()
	}
	for len(l.segments) > 1 && l.active().baseOffset >= offset {
		if err := l.active().remove(); err != nil {
			return err
		}
		l.segments = l.segments[:len(l.segments)-1]
	}
	if err := l.active().truncateTo(offset); err != nil {
		return err
	}
	if l.epochs.truncateFrom(offset) {
		return l.epochs.persist()
	}
	return nil
}

// Reset deletes all data and restarts the log at startOffset. Used when a
// follower is behind the leader's log start.
func (l *Log) Reset(startOffset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.segments {
		if err := s.remove(); err != nil {
			return err
		}
	}
	s, err := createSegment(l.dir, startOffset)
	if err != nil {
		return err
	}
	l.segments = []*segment{s}
	l.epochs.entries = nil
	return l.epochs.persist()
}

// ApplyRetention deletes whole segments that exceed the size or time limit
// (FR-5). The active segment is never deleted. It returns the number removed.
func (l *Log) ApplyRetention(now time.Time) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	removed := 0
	for len(l.segments) > 1 {
		oldest := l.segments[0]
		var total int64
		for _, s := range l.segments {
			total += s.size
		}
		overSize := l.opts.RetentionBytes > 0 && total-oldest.size >= l.opts.RetentionBytes
		overTime := l.opts.RetentionTime > 0 && now.Sub(oldest.modTime) > l.opts.RetentionTime
		if !overSize && !overTime {
			break
		}
		if err := oldest.remove(); err != nil {
			return removed, err
		}
		l.segments = l.segments[1:]
		removed++
	}
	return removed, nil
}

// Sync flushes unsynced writes to disk (used by the interval fsync policy).
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.dirty || l.closed {
		return nil
	}
	l.dirty = false
	return l.active().sync()
}

// Close syncs and closes all files.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	err := l.active().sync()
	l.closeSegments()
	return err
}

func (l *Log) closeSegments() {
	for _, s := range l.segments {
		s.close()
	}
}

// Dir returns the directory holding this log.
func (l *Log) Dir() string { return l.dir }

// ReadCheckpoint reads an int64 checkpoint file in the log directory.
func (l *Log) ReadCheckpoint(name string) (int64, bool) {
	b, err := os.ReadFile(filepath.Join(l.dir, name))
	if err != nil {
		return 0, false
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// WriteCheckpoint atomically writes an int64 checkpoint file.
func (l *Log) WriteCheckpoint(name string, v int64) error {
	path := filepath.Join(l.dir, name)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(v, 10)), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
