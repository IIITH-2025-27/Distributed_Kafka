// Package storage implements the on-disk partition log: append-only segment
// files of CRC32-checksummed records, a sparse offset index per segment, and a
// leader-epoch cache used by replication to detect divergent logs.
package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// Record is one entry in a partition log.
type Record struct {
	Offset      int64
	Timestamp   int64 // unix milliseconds
	LeaderEpoch int32
	// ProducerID and Sequence identify the record for idempotent producers
	// (0 = not idempotent). They are stored so that every replica, including
	// a newly elected leader, can rebuild the de-duplication state.
	ProducerID int64
	Sequence   int64
	Key        []byte
	Value      []byte
}

var (
	// ErrCorrupt is returned when a frame fails its length or CRC check.
	ErrCorrupt = errors.New("storage: corrupt record")
	// ErrOffsetOutOfRange is returned for reads outside [LogStartOffset, LogEndOffset].
	ErrOffsetOutOfRange = errors.New("storage: offset out of range")
	// ErrNonSequential is returned when replicated records do not continue the log.
	ErrNonSequential = errors.New("storage: records do not continue the log")
)

// On-disk frame:
//
//	[payloadLen uint32][crc32(payload) uint32][payload]
//
// payload:
//
//	offset int64 | timestamp int64 | leaderEpoch int32 |
//	producerID int64 | sequence int64 |
//	keyLen int32 | key | valueLen int32 | value
const (
	frameHeaderSize  = 8
	payloadFixedSize = 8 + 8 + 4 + 8 + 8 + 4 + 4
	maxPayloadSize   = 64 << 20
)

func frameSize(r *Record) int {
	return frameHeaderSize + payloadFixedSize + len(r.Key) + len(r.Value)
}

// appendFrame encodes r and appends the frame to dst.
func appendFrame(dst []byte, r *Record) []byte {
	payloadLen := payloadFixedSize + len(r.Key) + len(r.Value)
	start := len(dst)
	dst = append(dst, make([]byte, frameHeaderSize+payloadLen)...)
	b := dst[start:]
	binary.BigEndian.PutUint32(b[0:4], uint32(payloadLen))
	p := b[frameHeaderSize:]
	binary.BigEndian.PutUint64(p[0:8], uint64(r.Offset))
	binary.BigEndian.PutUint64(p[8:16], uint64(r.Timestamp))
	binary.BigEndian.PutUint32(p[16:20], uint32(r.LeaderEpoch))
	binary.BigEndian.PutUint64(p[20:28], uint64(r.ProducerID))
	binary.BigEndian.PutUint64(p[28:36], uint64(r.Sequence))
	binary.BigEndian.PutUint32(p[36:40], uint32(len(r.Key)))
	copy(p[40:], r.Key)
	o := 40 + len(r.Key)
	binary.BigEndian.PutUint32(p[o:o+4], uint32(len(r.Value)))
	copy(p[o+4:], r.Value)
	binary.BigEndian.PutUint32(b[4:8], crc32.ChecksumIEEE(p))
	return dst
}

// decodePayload verifies the checksum and decodes a frame payload. The
// returned record's Key and Value alias p.
func decodePayload(p []byte, crc uint32) (Record, error) {
	if len(p) < payloadFixedSize || crc32.ChecksumIEEE(p) != crc {
		return Record{}, ErrCorrupt
	}
	var r Record
	r.Offset = int64(binary.BigEndian.Uint64(p[0:8]))
	r.Timestamp = int64(binary.BigEndian.Uint64(p[8:16]))
	r.LeaderEpoch = int32(binary.BigEndian.Uint32(p[16:20]))
	r.ProducerID = int64(binary.BigEndian.Uint64(p[20:28]))
	r.Sequence = int64(binary.BigEndian.Uint64(p[28:36]))
	keyLen := int(binary.BigEndian.Uint32(p[36:40]))
	if keyLen < 0 || 40+keyLen+4 > len(p) {
		return Record{}, ErrCorrupt
	}
	r.Key = p[40 : 40+keyLen]
	o := 40 + keyLen
	valLen := int(binary.BigEndian.Uint32(p[o : o+4]))
	if valLen < 0 || o+4+valLen != len(p) {
		return Record{}, ErrCorrupt
	}
	r.Value = p[o+4 : o+4+valLen]
	return r, nil
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
