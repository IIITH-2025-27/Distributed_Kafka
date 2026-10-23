// Package verify compares what was produced with what was consumed. It
// confirms there are no gaps, counts duplicate deliveries, and checks that no
// acknowledged record was lost (FR-30, FR-31).
package verify

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sort"
)

// Produced is one acknowledged record, written by the producer CLI.
type Produced struct {
	Partition int32  `json:"p"`
	Offset    int64  `json:"o"`
	Key       string `json:"k"`
	Value     string `json:"v"`
}

// Consumed is one processed record, written by the consumer CLI.
type Consumed struct {
	Topic      string `json:"t"`
	Partition  int32  `json:"p"`
	Offset     int64  `json:"o"`
	Key        string `json:"k"`
	Value      string `json:"v"`
	Member     string `json:"m"`
	Generation int32  `json:"g"`
}

// PO identifies a record by partition and offset.
type PO struct {
	Partition int32
	Offset    int64
}

func (p PO) String() string { return fmt.Sprintf("p%d@%d", p.Partition, p.Offset) }

// Report is the verifier's result.
type Report struct {
	Produced        int              `json:"produced_acked"`
	Consumed        int              `json:"consumed_total"`
	Unique          int              `json:"consumed_unique"`
	Duplicates      int              `json:"duplicates"`
	DuplicatedRecs  int              `json:"records_delivered_more_than_once"`
	Gaps            int              `json:"gaps"`
	GapSample       []string         `json:"gap_sample,omitempty"`
	ValueMismatches int              `json:"value_mismatches"`
	LostAcked       int              `json:"lost_acked"`
	LostSample      []string         `json:"lost_sample,omitempty"`
	Committed       map[string]int64 `json:"committed_offsets,omitempty"`
	OK              bool             `json:"ok"`
}

// Verify checks consumed records against acknowledged ones and against the
// group's committed offsets. Every acknowledged record, and every offset below
// a committed offset, must have been processed at least once.
func Verify(produced []Produced, consumed []Consumed, committed map[int32]int64) Report {
	r := Report{Produced: len(produced), Consumed: len(consumed)}
	seen := map[PO]int{}
	values := map[PO]string{}
	for _, c := range consumed {
		k := PO{c.Partition, c.Offset}
		seen[k]++
		values[k] = c.Value
	}
	r.Unique = len(seen)
	for _, n := range seen {
		if n > 1 {
			r.Duplicates += n - 1
			r.DuplicatedRecs++
		}
	}

	expected := map[PO]string{}
	for _, p := range produced {
		expected[PO{p.Partition, p.Offset}] = p.Value
	}
	if len(committed) > 0 {
		r.Committed = map[string]int64{}
		for part, off := range committed {
			r.Committed[fmt.Sprintf("p%d", part)] = off
			for o := int64(0); o < off; o++ {
				k := PO{part, o}
				if _, ok := expected[k]; !ok {
					expected[k] = ""
				}
			}
		}
	}
	var missing []PO
	for k, v := range expected {
		got, ok := values[k]
		if !ok {
			missing = append(missing, k)
			continue
		}
		if v != "" && got != v {
			r.ValueMismatches++
		}
	}
	sort.Slice(missing, func(i, j int) bool {
		if missing[i].Partition != missing[j].Partition {
			return missing[i].Partition < missing[j].Partition
		}
		return missing[i].Offset < missing[j].Offset
	})
	r.Gaps = len(missing)
	for i := 0; i < len(missing) && i < 20; i++ {
		r.GapSample = append(r.GapSample, missing[i].String())
	}
	r.OK = r.Gaps == 0 && r.ValueMismatches == 0
	return r
}

// CheckLog checks that every acknowledged record is still in the log with the
// same value (no acknowledged event lost after a broker failure).
func CheckLog(produced []Produced, log map[PO]string, r *Report) {
	var lost []PO
	for _, p := range produced {
		k := PO{p.Partition, p.Offset}
		if v, ok := log[k]; !ok || v != p.Value {
			lost = append(lost, k)
		}
	}
	sort.Slice(lost, func(i, j int) bool {
		if lost[i].Partition != lost[j].Partition {
			return lost[i].Partition < lost[j].Partition
		}
		return lost[i].Offset < lost[j].Offset
	})
	r.LostAcked = len(lost)
	for i := 0; i < len(lost) && i < 20; i++ {
		r.LostSample = append(r.LostSample, lost[i].String())
	}
	if r.LostAcked > 0 {
		r.OK = false
	}
}

// ReadJSONL decodes one JSON object per line from each file.
func ReadJSONL[T any](paths []string) ([]T, error) {
	var out []T
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 16<<20)
		line := 0
		for sc.Scan() {
			line++
			b := sc.Bytes()
			if len(b) == 0 {
				continue
			}
			var v T
			if err := json.Unmarshal(b, &v); err != nil {
				// A process killed mid-write can leave a torn last line.
				continue
			}
			out = append(out, v)
		}
		err = sc.Err()
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return out, nil
}
