package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const (
	logSuffix   = ".log"
	indexSuffix = ".index"
	// indexIntervalBytes is the spacing of sparse index entries.
	indexIntervalBytes = 4096
	indexEntrySize     = 16
)

type indexEntry struct {
	offset int64
	pos    int64
}

// segment is one log file plus its sparse offset index.
type segment struct {
	dir        string
	baseOffset int64
	nextOffset int64
	size       int64
	modTime    time.Time

	log       *os.File
	indexFile *os.File
	index     []indexEntry
	lastIndex int64 // file position of the last index entry
}

func segmentPath(dir string, base int64, suffix string) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", base, suffix))
}

// createSegment creates a new, empty segment that starts at base.
func createSegment(dir string, base int64) (*segment, error) {
	logF, err := os.OpenFile(segmentPath(dir, base, logSuffix), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	idxF, err := os.OpenFile(segmentPath(dir, base, indexSuffix), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		logF.Close()
		return nil, err
	}
	return &segment{
		dir: dir, baseOffset: base, nextOffset: base,
		log: logF, indexFile: idxF, lastIndex: -indexIntervalBytes, modTime: time.Now(),
	}, nil
}

// openSegment opens an existing segment. It loads the index file, then scans
// the log from the last indexed position to the end, validating every CRC.
// A torn or corrupt tail is truncated (FR-3).
func openSegment(dir string, base int64) (*segment, error) {
	logF, err := os.OpenFile(segmentPath(dir, base, logSuffix), os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	idxF, err := os.OpenFile(segmentPath(dir, base, indexSuffix), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		logF.Close()
		return nil, err
	}
	st, err := logF.Stat()
	if err != nil {
		logF.Close()
		idxF.Close()
		return nil, err
	}
	s := &segment{dir: dir, baseOffset: base, nextOffset: base, log: logF, indexFile: idxF,
		lastIndex: -indexIntervalBytes, modTime: st.ModTime()}
	fileSize := st.Size()

	if err := s.loadIndex(fileSize); err != nil {
		s.close()
		return nil, err
	}

	// Scan from the last trusted index entry to the end of the file.
	scanFrom := int64(0)
	if n := len(s.index); n > 0 {
		scanFrom = s.index[n-1].pos
		s.index = s.index[:n-1] // re-added by the scan
		s.lastIndex = -indexIntervalBytes
		if n > 1 {
			s.lastIndex = s.index[n-2].pos
		}
	}
	validEnd := scanFrom
	err = s.scan(scanFrom, fileSize, func(r *Record, pos int64, size int) bool {
		if pos-s.lastIndex >= indexIntervalBytes || len(s.index) == 0 {
			s.index = append(s.index, indexEntry{offset: r.Offset, pos: pos})
			s.lastIndex = pos
		}
		s.nextOffset = r.Offset + 1
		validEnd = pos + int64(size)
		return true
	})
	if err != nil && !errors.Is(err, ErrCorrupt) && !errors.Is(err, io.ErrUnexpectedEOF) {
		s.close()
		return nil, err
	}
	if validEnd < fileSize {
		if err := logF.Truncate(validEnd); err != nil {
			s.close()
			return nil, err
		}
	}
	s.size = validEnd
	if err := s.rewriteIndex(); err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *segment) loadIndex(fileSize int64) error {
	data, err := io.ReadAll(io.NewSectionReader(s.indexFile, 0, 1<<40))
	if err != nil {
		return err
	}
	for i := 0; i+indexEntrySize <= len(data); i += indexEntrySize {
		e := indexEntry{
			offset: int64(binary.BigEndian.Uint64(data[i : i+8])),
			pos:    int64(binary.BigEndian.Uint64(data[i+8 : i+16])),
		}
		// Drop entries that are out of order or point past the file.
		if e.pos >= fileSize || e.offset < s.baseOffset {
			break
		}
		if n := len(s.index); n > 0 && (e.pos <= s.index[n-1].pos || e.offset <= s.index[n-1].offset) {
			break
		}
		s.index = append(s.index, e)
		s.lastIndex = e.pos
	}
	return nil
}

func (s *segment) rewriteIndex() error {
	buf := make([]byte, 0, len(s.index)*indexEntrySize)
	for _, e := range s.index {
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.offset))
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.pos))
	}
	if err := s.indexFile.Truncate(0); err != nil {
		return err
	}
	_, err := s.indexFile.WriteAt(buf, 0)
	return err
}

// scan decodes frames in [from, limit) and calls fn for each one. fn returns
// false to stop. The record passed to fn is only valid during the call.
func (s *segment) scan(from, limit int64, fn func(r *Record, pos int64, size int) bool) error {
	if from >= limit {
		return nil
	}
	br := bufio.NewReaderSize(io.NewSectionReader(s.log, from, limit-from), 64<<10)
	pos := from
	var hdr [frameHeaderSize]byte
	var payload []byte
	for pos < limit {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return io.ErrUnexpectedEOF
		}
		n := binary.BigEndian.Uint32(hdr[0:4])
		crc := binary.BigEndian.Uint32(hdr[4:8])
		if n < payloadFixedSize || n > maxPayloadSize {
			return ErrCorrupt
		}
		if cap(payload) < int(n) {
			payload = make([]byte, n)
		}
		payload = payload[:n]
		if _, err := io.ReadFull(br, payload); err != nil {
			return io.ErrUnexpectedEOF
		}
		r, err := decodePayload(payload, crc)
		if err != nil {
			return err
		}
		size := frameHeaderSize + int(n)
		if !fn(&r, pos, size) {
			return nil
		}
		pos += int64(size)
	}
	return nil
}

// positionFor returns the file position from which to scan for offset.
func (s *segment) positionFor(offset int64) int64 {
	i := sort.Search(len(s.index), func(i int) bool { return s.index[i].offset > offset })
	if i == 0 {
		return 0
	}
	return s.index[i-1].pos
}

// appendBatch writes already-numbered records to the end of the segment.
func (s *segment) appendBatch(recs []Record) error {
	total := 0
	for i := range recs {
		total += frameSize(&recs[i])
	}
	buf := make([]byte, 0, total)
	var newIdx []byte
	pos := s.size
	for i := range recs {
		if pos-s.lastIndex >= indexIntervalBytes || len(s.index) == 0 {
			e := indexEntry{offset: recs[i].Offset, pos: pos}
			s.index = append(s.index, e)
			s.lastIndex = pos
			newIdx = binary.BigEndian.AppendUint64(newIdx, uint64(e.offset))
			newIdx = binary.BigEndian.AppendUint64(newIdx, uint64(e.pos))
		}
		before := len(buf)
		buf = appendFrame(buf, &recs[i])
		pos += int64(len(buf) - before)
	}
	if _, err := s.log.WriteAt(buf, s.size); err != nil {
		return err
	}
	if len(newIdx) > 0 {
		st, err := s.indexFile.Stat()
		if err != nil {
			return err
		}
		if _, err := s.indexFile.WriteAt(newIdx, st.Size()); err != nil {
			return err
		}
	}
	s.size = pos
	s.nextOffset = recs[len(recs)-1].Offset + 1
	s.modTime = time.Now()
	return nil
}

// read returns records with offset >= from and < maxOffset, stopping once
// maxBytes is reached (at least one record is always returned if available).
func (s *segment) read(from, maxOffset int64, maxBytes int, out []Record, used *int) ([]Record, error) {
	start := s.positionFor(from)
	err := s.scan(start, s.size, func(r *Record, pos int64, size int) bool {
		if r.Offset < from {
			return true
		}
		if r.Offset >= maxOffset {
			return false
		}
		if len(out) > 0 && *used+size > maxBytes {
			return false
		}
		out = append(out, Record{
			Offset: r.Offset, Timestamp: r.Timestamp, LeaderEpoch: r.LeaderEpoch,
			ProducerID: r.ProducerID, Sequence: r.Sequence,
			Key: cloneBytes(r.Key), Value: cloneBytes(r.Value),
		})
		*used += size
		return true
	})
	return out, err
}

// truncateTo removes every record with offset >= offset.
func (s *segment) truncateTo(offset int64) error {
	if offset >= s.nextOffset {
		return nil
	}
	cut := s.size
	if offset <= s.baseOffset {
		cut = 0
	} else {
		start := s.positionFor(offset)
		err := s.scan(start, s.size, func(r *Record, pos int64, size int) bool {
			if r.Offset >= offset {
				cut = pos
				return false
			}
			return true
		})
		if err != nil {
			return err
		}
	}
	if err := s.log.Truncate(cut); err != nil {
		return err
	}
	s.size = cut
	s.nextOffset = offset
	if offset < s.baseOffset {
		s.nextOffset = s.baseOffset
	}
	keep := s.index[:0]
	for _, e := range s.index {
		if e.offset < offset && e.pos < cut {
			keep = append(keep, e)
		}
	}
	s.index = keep
	s.lastIndex = -indexIntervalBytes
	if n := len(s.index); n > 0 {
		s.lastIndex = s.index[n-1].pos
	}
	return s.rewriteIndex()
}

func (s *segment) sync() error {
	if err := s.log.Sync(); err != nil {
		return err
	}
	return s.indexFile.Sync()
}

func (s *segment) close() error {
	err1 := s.log.Close()
	err2 := s.indexFile.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

func (s *segment) remove() error {
	s.close()
	if err := os.Remove(segmentPath(s.dir, s.baseOffset, logSuffix)); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Remove(segmentPath(s.dir, s.baseOffset, indexSuffix)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
