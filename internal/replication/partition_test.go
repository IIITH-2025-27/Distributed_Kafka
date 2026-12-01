package replication

import (
	"context"
	"testing"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/storage"
)

// soloLeader opens a single-replica partition led by broker 0.
func soloLeader(t *testing.T, dir string) *Partition {
	t.Helper()
	p, err := NewPartition("t", 0, dir, storage.Options{}, Config{BrokerID: 0, MinInsyncReplicas: 1,
		ReplicaLagTimeMax: time.Second, AppendQueueSize: 16}, Deps{Metrics: metrics.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	p.Update(metadata.PartitionState{Partition: 0, Replicas: []int32{0}, Leader: 0, LeaderEpoch: 1, ISR: []int32{0}})
	return p
}

func batch(n int) []storage.Record {
	out := make([]storage.Record, n)
	for i := range out {
		out[i] = storage.Record{Value: []byte{byte(i)}}
	}
	return out
}

// A batch retried after a lost acknowledgement must not be appended twice,
// and the same must hold after the partition is reopened (new leader), since
// the producer id and sequence numbers are stored in the log.
func TestIdempotentProduceDropsRetries(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	p := soloLeader(t, dir)
	const pid = 42

	first, err := p.ProduceIdempotent(ctx, batch(5), -1, time.Second, pid, 0)
	if err != nil || first.Duplicate || first.Base != 0 {
		t.Fatalf("first append: %+v %v", first, err)
	}
	retry, err := p.ProduceIdempotent(ctx, batch(5), -1, time.Second, pid, 0)
	if err != nil || !retry.Duplicate || retry.Base != first.Base {
		t.Fatalf("retry should be acknowledged as a duplicate at the original offset: %+v %v", retry, err)
	}
	next, err := p.ProduceIdempotent(ctx, batch(3), -1, time.Second, pid, 5)
	if err != nil || next.Duplicate || next.Base != 5 {
		t.Fatalf("next batch: %+v %v", next, err)
	}
	// a different producer is independent
	other, err := p.ProduceIdempotent(ctx, batch(2), -1, time.Second, 7, 0)
	if err != nil || other.Duplicate {
		t.Fatalf("other producer: %+v %v", other, err)
	}
	// non-idempotent producers are never de-duplicated
	if _, err := p.Produce(ctx, batch(1), -1, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Produce(ctx, batch(1), -1, time.Second); err != nil {
		t.Fatal(err)
	}
	if leo := p.Log.LogEndOffset(); leo != 12 {
		t.Fatalf("log end offset %d, want 12 (5+3+2+1+1)", leo)
	}
	recs, _ := p.Log.Read(0, 1<<20, -1)
	if recs[6].ProducerID != pid || recs[6].Sequence != 6 {
		t.Fatalf("producer id/sequence not stored: %+v", recs[6])
	}
	p.Close()

	// Reopen: the de-duplication state is rebuilt from the log.
	p2 := soloLeader(t, dir)
	defer p2.Close()
	again, err := p2.ProduceIdempotent(ctx, batch(3), -1, time.Second, pid, 5)
	if err != nil || !again.Duplicate || again.Base != 5 {
		t.Fatalf("retry after reopen: %+v %v", again, err)
	}
	if leo := p2.Log.LogEndOffset(); leo != 12 {
		t.Fatalf("retry after reopen was appended: leo %d", leo)
	}
}
