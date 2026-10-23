package client

import (
	"context"
	"fmt"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/rpc"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// Admin wraps cluster administration calls.
type Admin struct {
	Cluster *Cluster
}

// NewAdmin connects to a comma-separated broker list.
func NewAdmin(brokers string) *Admin { return &Admin{Cluster: NewCluster(brokers)} }

// Close releases connections.
func (a *Admin) Close() { a.Cluster.Close() }

// CreateTopic asks the active controller to create a topic. It retries while
// a controller is being elected.
func (a *Admin) CreateTopic(ctx context.Context, name string, partitions, rf int32) error {
	for attempt := 0; attempt < 30; attempt++ {
		if err := a.Cluster.Refresh(ctx); err != nil {
			if !sleepCtx(ctx, 500*time.Millisecond) {
				return ctx.Err()
			}
			continue
		}
		_, addr, err := a.Cluster.Controller(ctx)
		if err != nil {
			if !sleepCtx(ctx, 500*time.Millisecond) {
				return ctx.Err()
			}
			continue
		}
		cli, err := a.Cluster.Pool.Controller(addr)
		if err != nil {
			return err
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := cli.CreateTopic(cctx, &pb.CreateTopicRequest{Name: name, Partitions: partitions, ReplicationFactor: rf})
		cancel()
		if err == nil {
			switch resp.Code {
			case pb.ErrorCode_OK:
				// Wait until metadata shows a leader for every partition.
				for i := 0; i < 50; i++ {
					a.Cluster.Refresh(ctx)
					if a.allLeaders(name) {
						return nil
					}
					sleepCtx(ctx, 100*time.Millisecond)
				}
				return nil
			case pb.ErrorCode_TOPIC_ALREADY_EXISTS:
				return &rpc.CodeError{Code: resp.Code, Msg: resp.Message}
			case pb.ErrorCode_NOT_CONTROLLER:
			default:
				return fmt.Errorf("create topic: %s %s", resp.Code, resp.Message)
			}
		}
		if !sleepCtx(ctx, 500*time.Millisecond) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("create topic: no active controller")
}

func (a *Admin) allLeaders(topic string) bool {
	parts, ok := a.Cluster.Topics()[topic]
	if !ok || len(parts) == 0 {
		return false
	}
	for _, p := range parts {
		if p.Leader < 0 {
			return false
		}
	}
	return true
}

// Metadata returns fresh cluster metadata.
func (a *Admin) Metadata(ctx context.Context) (*pb.MetadataResponse, error) {
	if err := a.Cluster.Refresh(ctx); err != nil {
		return nil, err
	}
	_, addr, err := a.Cluster.Controller(ctx)
	if err != nil {
		return nil, err
	}
	cli, err := a.Cluster.Pool.Broker(addr)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return cli.Metadata(cctx, &pb.MetadataRequest{})
}

// DescribeGroup returns a group's state from the coordinator.
func (a *Admin) DescribeGroup(ctx context.Context, group string) (*pb.DescribeGroupResponse, error) {
	for attempt := 0; attempt < 20; attempt++ {
		cli, _, err := a.Cluster.Coordinator(ctx)
		if err == nil {
			cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			var resp *pb.DescribeGroupResponse
			resp, err = cli.DescribeGroup(cctx, &pb.DescribeGroupRequest{GroupId: group})
			cancel()
			if err == nil && resp.Code == pb.ErrorCode_OK {
				return resp, nil
			}
		}
		a.Cluster.Refresh(ctx)
		if !sleepCtx(ctx, 250*time.Millisecond) {
			return nil, ctx.Err()
		}
	}
	return nil, fmt.Errorf("describe group: coordinator unavailable")
}

// HighWatermark returns a partition's high watermark from its leader.
func (a *Admin) HighWatermark(ctx context.Context, topic string, partition int32) (int64, error) {
	addr, err := a.Cluster.Leader(ctx, topic, partition)
	if err != nil {
		a.Cluster.Refresh(ctx)
		return 0, err
	}
	cli, err := a.Cluster.Pool.Broker(addr)
	if err != nil {
		return 0, err
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := cli.Fetch(cctx, &pb.FetchRequest{Topic: topic, Partition: partition, Offset: 0, MaxBytes: 1})
	if err != nil {
		a.Cluster.Refresh(ctx)
		return 0, err
	}
	if resp.Code != pb.ErrorCode_OK && resp.Code != pb.ErrorCode_OFFSET_OUT_OF_RANGE {
		a.Cluster.Refresh(ctx)
		return 0, &rpc.CodeError{Code: resp.Code}
	}
	return resp.HighWatermark, nil
}

// SetFaults injects network faults into one broker (by address).
func (a *Admin) SetFaults(ctx context.Context, addr string, isolated bool, delay time.Duration, drop float64) error {
	cli, err := a.Cluster.Pool.Admin(addr)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err = cli.SetFaults(cctx, &pb.SetFaultsRequest{Isolated: isolated, DelayMs: delay.Milliseconds(), DropRate: drop})
	return err
}

// ReadPartition reads a partition from its leader, from the log start up to
// the high watermark, calling fn for every record.
func (a *Admin) ReadPartition(ctx context.Context, topic string, partition int32, fn func(*pb.Record)) error {
	offset := int64(0)
	for {
		addr, err := a.Cluster.Leader(ctx, topic, partition)
		if err != nil {
			return err
		}
		cli, err := a.Cluster.Pool.Broker(addr)
		if err != nil {
			return err
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := cli.Fetch(cctx, &pb.FetchRequest{Topic: topic, Partition: partition, Offset: offset, MaxBytes: 4 << 20})
		cancel()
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
			return nil
		default:
			return &rpc.CodeError{Code: resp.Code}
		}
		if len(resp.Records) == 0 {
			return nil
		}
		for _, r := range resp.Records {
			fn(r)
		}
		offset = resp.Records[len(resp.Records)-1].Offset + 1
		if offset >= resp.HighWatermark {
			return nil
		}
	}
}
