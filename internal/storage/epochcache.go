package storage

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const epochCheckpointFile = "leader-epoch-checkpoint"

// EpochEntry records the first offset written in a leader epoch.
type EpochEntry struct {
	Epoch       int32
	StartOffset int64
}

// epochCache is the ordered list of (epoch, start offset) pairs for a log.
// Followers use it to find where their log diverges from the leader's.
type epochCache struct {
	path    string
	entries []EpochEntry
}

func loadEpochCache(dir string) (*epochCache, error) {
	c := &epochCache{path: filepath.Join(dir, epochCheckpointFile)}
	f, err := os.Open(c.path)
	if os.IsNotExist(err) {
		return c, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e EpochEntry
		if _, err := fmt.Sscanf(line, "%d %d", &e.Epoch, &e.StartOffset); err != nil {
			return nil, fmt.Errorf("epoch checkpoint: %w", err)
		}
		c.entries = append(c.entries, e)
	}
	return c, sc.Err()
}

func (c *epochCache) persist() error {
	var b strings.Builder
	for _, e := range c.entries {
		fmt.Fprintf(&b, "%d %d\n", e.Epoch, e.StartOffset)
	}
	tmp := c.path + ".tmp"
	if err := os.WriteFile(tmp, []byte(b.String()), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, c.path)
}

func (c *epochCache) latest() int32 {
	if len(c.entries) == 0 {
		return -1
	}
	return c.entries[len(c.entries)-1].Epoch
}

// assign notes that a record with the given epoch was written at offset.
// It returns true if a new entry was added.
func (c *epochCache) assign(epoch int32, offset int64) bool {
	if epoch < 0 || epoch <= c.latest() {
		return false
	}
	c.entries = append(c.entries, EpochEntry{Epoch: epoch, StartOffset: offset})
	return true
}

// truncateFrom drops entries that start at or after offset.
func (c *epochCache) truncateFrom(offset int64) bool {
	i := sort.Search(len(c.entries), func(i int) bool { return c.entries[i].StartOffset >= offset })
	if i == len(c.entries) {
		return false
	}
	c.entries = c.entries[:i]
	return true
}

// endOffsetFor returns the largest epoch <= requested, and the offset where
// that epoch ends (the start of the next epoch, or logEnd for the latest).
// If no such epoch exists it returns (-1, start of the first epoch or logEnd).
func (c *epochCache) endOffsetFor(epoch int32, logEnd int64) (int32, int64) {
	i := sort.Search(len(c.entries), func(i int) bool { return c.entries[i].Epoch > epoch })
	if i == 0 {
		if len(c.entries) == 0 {
			return -1, logEnd
		}
		return -1, c.entries[0].StartOffset
	}
	found := c.entries[i-1].Epoch
	if i < len(c.entries) {
		return found, c.entries[i].StartOffset
	}
	return found, logEnd
}
