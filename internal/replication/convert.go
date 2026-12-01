package replication

import (
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/storage"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// ToPB converts storage records to protobuf records.
func ToPB(recs []storage.Record) []*pb.Record {
	out := make([]*pb.Record, len(recs))
	for i := range recs {
		r := &recs[i]
		out[i] = &pb.Record{Offset: r.Offset, Key: r.Key, Value: r.Value, Timestamp: r.Timestamp, LeaderEpoch: r.LeaderEpoch,
			ProducerId: r.ProducerID, Sequence: r.Sequence}
	}
	return out
}

// FromPB converts protobuf records to storage records.
func FromPB(recs []*pb.Record) []storage.Record {
	out := make([]storage.Record, len(recs))
	for i, r := range recs {
		out[i] = storage.Record{Offset: r.Offset, Key: r.Key, Value: r.Value, Timestamp: r.Timestamp, LeaderEpoch: r.LeaderEpoch,
			ProducerID: r.ProducerId, Sequence: r.Sequence}
	}
	return out
}
