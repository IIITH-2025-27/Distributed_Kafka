package broker

import (
	"context"
	"errors"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/faults"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/replication"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

// dataServer implements the Broker gRPC service (produce, fetch, replica
// fetch, metadata).
type dataServer struct {
	pb.UnimplementedBrokerServer
	b *Broker
}

func (s *dataServer) missingCode(topic string) pb.ErrorCode {
	if _, ok := s.b.fsm.Topic(topic); !ok {
		return pb.ErrorCode_UNKNOWN_TOPIC
	}
	return pb.ErrorCode_NOT_LEADER
}

// checkInternalEpoch guards __consumer_offsets: only the current coordinator,
// identified by the controller epoch, may write or replay it (FR-38).
func (s *dataServer) checkInternalEpoch(epoch uint64) bool {
	current, _ := s.b.fsm.Controller()
	return epoch > 0 && epoch >= current
}

func (s *dataServer) Produce(ctx context.Context, req *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	m := s.b.metrics
	if req.Topic == metadata.OffsetsTopic && !s.checkInternalEpoch(req.ControllerEpoch) {
		m.Counter("stale_controller_writes_rejected").Inc()
		return &pb.ProduceResponse{Code: pb.ErrorCode_ERR_STALE_CONTROLLER,
			Message: "write to internal topic with an old controller epoch"}, nil
	}
	if len(req.Records) == 0 {
		return &pb.ProduceResponse{Code: pb.ErrorCode_INVALID_REQUEST, Message: "no records"}, nil
	}
	p := s.b.replicas.Get(req.Topic, req.Partition)
	if p == nil {
		return &pb.ProduceResponse{Code: s.missingCode(req.Topic)}, nil
	}
	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = s.b.cfg.Replication.RequestTimeout
	}
	acks := req.Acks
	if acks == 0 {
		acks = 1
	}
	start := time.Now()
	res, err := p.ProduceIdempotent(ctx, replication.FromPB(req.Records), acks, timeout, req.ProducerId, req.BaseSequence)
	switch {
	case err == nil:
		if res.Duplicate {
			m.Counter("produce_duplicates_acknowledged").Add(int64(len(req.Records)))
		} else {
			m.Counter("records_produced").Add(int64(len(req.Records)))
		}
		m.Timer("produce_latency").Observe(time.Since(start))
		return &pb.ProduceResponse{Code: pb.ErrorCode_OK, BaseOffset: res.Base, Duplicate: res.Duplicate}, nil
	case errors.Is(err, replication.ErrNotLeader):
		return &pb.ProduceResponse{Code: pb.ErrorCode_NOT_LEADER}, nil
	case errors.Is(err, replication.ErrBackpressure):
		retry := 20 + int64(p.QueueDepth())/10
		return &pb.ProduceResponse{Code: pb.ErrorCode_ERR_BACKPRESSURE, RetryAfterMs: retry,
			Message: "append queue full"}, nil
	case errors.Is(err, replication.ErrNotEnoughReplicas):
		return &pb.ProduceResponse{Code: pb.ErrorCode_NOT_ENOUGH_REPLICAS}, nil
	case errors.Is(err, replication.ErrTimeout):
		return &pb.ProduceResponse{Code: pb.ErrorCode_REQUEST_TIMED_OUT}, nil
	default:
		return &pb.ProduceResponse{Code: pb.ErrorCode_INTERNAL_ERROR, Message: err.Error()}, nil
	}
}

func (s *dataServer) Fetch(ctx context.Context, req *pb.FetchRequest) (*pb.FetchResponse, error) {
	if req.ReadToLeo && !s.checkInternalEpoch(req.ControllerEpoch) {
		return &pb.FetchResponse{Code: pb.ErrorCode_ERR_STALE_CONTROLLER}, nil
	}
	p := s.b.replicas.Get(req.Topic, req.Partition)
	if p == nil {
		return &pb.FetchResponse{Code: s.missingCode(req.Topic)}, nil
	}
	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	maxWait := time.Duration(req.MaxWaitMs) * time.Millisecond
	if maxWait > 5*time.Second {
		maxWait = 5 * time.Second
	}
	resp, err := p.Fetch(ctx, req.Offset, maxBytes, maxWait, req.ReadToLeo)
	if errors.Is(err, replication.ErrNotLeader) {
		return &pb.FetchResponse{Code: pb.ErrorCode_NOT_LEADER}, nil
	}
	if err != nil {
		return &pb.FetchResponse{Code: pb.ErrorCode_INTERNAL_ERROR}, nil
	}
	s.b.metrics.Counter("records_fetched").Add(int64(len(resp.Records)))
	return resp, nil
}

func (s *dataServer) ReplicaFetch(ctx context.Context, req *pb.ReplicaFetchRequest) (*pb.ReplicaFetchResponse, error) {
	p := s.b.replicas.Get(req.Topic, req.Partition)
	if p == nil {
		return &pb.ReplicaFetchResponse{Code: s.missingCode(req.Topic), DivergingEndOffset: -1, DivergingEpoch: -1}, nil
	}
	return p.HandleReplicaFetch(ctx, req), nil
}

func (s *dataServer) Metadata(ctx context.Context, req *pb.MetadataRequest) (*pb.MetadataResponse, error) {
	epoch, cid := s.b.fsm.Controller()
	resp := &pb.MetadataResponse{ControllerId: cid, ControllerEpoch: epoch}
	for _, b := range s.b.fsm.Brokers() {
		resp.Brokers = append(resp.Brokers, &pb.BrokerInfo{Id: b.ID, Addr: b.Addr})
	}
	want := map[string]bool{}
	for _, t := range req.Topics {
		want[t] = true
	}
	for _, t := range s.b.fsm.Topics() {
		if len(want) > 0 && !want[t.Name] {
			continue
		}
		tm := &pb.TopicMetadata{Name: t.Name}
		for _, ps := range t.Partitions {
			tm.Partitions = append(tm.Partitions, &pb.PartitionMetadata{
				Partition: ps.Partition, Leader: ps.Leader, LeaderEpoch: ps.LeaderEpoch,
				Replicas: ps.Replicas, Isr: ps.ISR,
			})
		}
		resp.Topics = append(resp.Topics, tm)
	}
	return resp, nil
}

// adminServer implements fault injection. It is exempt from the fault
// interceptors so an isolated broker can always be healed.
type adminServer struct {
	pb.UnimplementedAdminServer
	b *Broker
}

func (a *adminServer) SetFaults(ctx context.Context, req *pb.SetFaultsRequest) (*pb.SetFaultsResponse, error) {
	faults.Set(req.Isolated, time.Duration(req.DelayMs)*time.Millisecond, req.DropRate)
	a.b.log.Warn("faults updated", "isolated", req.Isolated, "delay_ms", req.DelayMs, "drop_rate", req.DropRate)
	return &pb.SetFaultsResponse{Code: pb.ErrorCode_OK}, nil
}
