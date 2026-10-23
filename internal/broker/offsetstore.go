package broker

import (
	"context"
	"fmt"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/rpc"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// offsetStore writes committed offsets to the replicated __consumer_offsets
// topic through its partition leaders (FR-18). Every request carries the
// controller epoch, so leaders reject writes from a deposed coordinator
// (FR-38).
type offsetStore struct {
	fsm  *metadata.FSM
	pool *rpc.Pool
}

func (o *offsetStore) NumPartitions() int32 { return o.fsm.PartitionCount(metadata.OffsetsTopic) }

func (o *offsetStore) leader(partition int32) (pb.BrokerClient, error) {
	ps, ok := o.fsm.Partition(metadata.OffsetsTopic, partition)
	if !ok {
		return nil, rpc.Errorf(pb.ErrorCode_UNKNOWN_TOPIC, "%s not created yet", metadata.OffsetsTopic)
	}
	if ps.Leader < 0 {
		return nil, rpc.Errorf(pb.ErrorCode_NOT_LEADER, "%s-%d is offline", metadata.OffsetsTopic, partition)
	}
	b, ok := o.fsm.Broker(ps.Leader)
	if !ok {
		return nil, rpc.Errorf(pb.ErrorCode_NOT_LEADER, "unknown broker %d", ps.Leader)
	}
	return o.pool.Broker(b.Addr)
}

func (o *offsetStore) Append(ctx context.Context, partition int32, key, value []byte, epoch uint64) error {
	cli, err := o.leader(partition)
	if err != nil {
		return err
	}
	resp, err := cli.Produce(ctx, &pb.ProduceRequest{
		Topic: metadata.OffsetsTopic, Partition: partition, Acks: -1, TimeoutMs: 5000,
		ControllerEpoch: epoch, Records: []*pb.Record{{Key: key, Value: value}},
	})
	if err != nil {
		return rpc.Errorf(pb.ErrorCode_REQUEST_TIMED_OUT, "%v", err)
	}
	if resp.Code != pb.ErrorCode_OK {
		return &rpc.CodeError{Code: resp.Code, Msg: resp.Message}
	}
	return nil
}

// Replay reads every partition of the offsets topic from the start to the log
// end and passes each value to fn. A missing offsets topic replays nothing.
func (o *offsetStore) Replay(ctx context.Context, epoch uint64, fn func(value []byte)) error {
	n := o.NumPartitions()
	for p := int32(0); p < n; p++ {
		cli, err := o.leader(p)
		if err != nil {
			return err
		}
		offset := int64(0)
		for {
			resp, err := cli.Fetch(ctx, &pb.FetchRequest{
				Topic: metadata.OffsetsTopic, Partition: p, Offset: offset, MaxBytes: 4 << 20,
				ReadToLeo: true, ControllerEpoch: epoch,
			})
			if err != nil {
				return err
			}
			switch resp.Code {
			case pb.ErrorCode_OK:
			case pb.ErrorCode_OFFSET_OUT_OF_RANGE:
				if offset < resp.LogStartOffset {
					offset = resp.LogStartOffset
					continue
				}
				return fmt.Errorf("replay %s-%d: offset %d out of range", metadata.OffsetsTopic, p, offset)
			default:
				return &rpc.CodeError{Code: resp.Code}
			}
			if len(resp.Records) == 0 {
				break
			}
			for _, r := range resp.Records {
				fn(r.Value)
			}
			offset = resp.Records[len(resp.Records)-1].Offset + 1
			if offset >= resp.LogEndOffset {
				break
			}
		}
	}
	return nil
}
