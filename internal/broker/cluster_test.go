package broker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/client"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/config"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metadata"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

type testCluster struct {
	brokers map[int32]*Broker
	addrs   map[int32]string
	list    string
}

func startCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	tc := &testCluster{brokers: map[int32]*Broker{}, addrs: map[int32]string{}}
	var voters []metadata.Voter
	raftAddrs := map[int32]string{}
	for i := int32(0); i < int32(n); i++ {
		tc.addrs[i] = freePort(t)
		raftAddrs[i] = freePort(t)
		voters = append(voters, metadata.Voter{ID: i, RaftAddr: raftAddrs[i]})
	}
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	for i := int32(0); i < int32(n); i++ {
		cfg := config.Default()
		cfg.Broker = config.BrokerSection{ID: i, Addr: tc.addrs[i], ListenAddr: tc.addrs[i],
			RaftAddr: raftAddrs[i], RaftListenAddr: raftAddrs[i], DataDir: t.TempDir()}
		cfg.Controller.Voters = voters
		cfg.Controller.BrokerSessionTimeout = 1500 * time.Millisecond
		cfg.Controller.HeartbeatInterval = 200 * time.Millisecond
		cfg.Replication.ReplicaLagTimeMax = time.Second
		cfg.Group.RebalanceDelay = 100 * time.Millisecond
		b, err := New(cfg, log)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		tc.brokers[i] = b
		if tc.list != "" {
			tc.list += ","
		}
		tc.list += tc.addrs[i]
	}
	t.Cleanup(func() {
		for _, b := range tc.brokers {
			b.Stop()
		}
	})
	return tc
}

func (tc *testCluster) stop(id int32) {
	tc.brokers[id].Stop()
	delete(tc.brokers, id)
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func produce(t *testing.T, brokers, topic string, from, n int) map[string]bool {
	t.Helper()
	p := client.NewProducer(client.ProducerConfig{Brokers: brokers, Acks: -1})
	defer p.Close()
	var mu sync.Mutex
	acked := map[string]bool{}
	var failed error
	for i := from; i < from+n; i++ {
		v := fmt.Sprintf("v%d", i)
		err := p.Send(context.Background(), topic, []byte(fmt.Sprintf("k%d", i%10)), []byte(v),
			func(md client.RecordMetadata, err error) {
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failed = err
					return
				}
				acked[v] = true
			})
		if err != nil {
			t.Fatal(err)
		}
	}
	p.Flush()
	if failed != nil {
		t.Fatalf("produce failed: %v", failed)
	}
	return acked
}

func consumeAll(t *testing.T, brokers, group, topic string, want map[string]bool, timeout time.Duration) map[string]int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var mu sync.Mutex
	got := map[string]int{}
	c := client.NewConsumer(client.ConsumerConfig{
		Brokers: brokers, GroupID: group, Topics: []string{topic},
		SessionTimeout: 2 * time.Second, HeartbeatInterval: 200 * time.Millisecond,
	})
	go func() {
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for range tick.C {
			mu.Lock()
			done := true
			for v := range want {
				if got[v] == 0 {
					done = false
					break
				}
			}
			mu.Unlock()
			if done || ctx.Err() != nil {
				cancel()
				return
			}
		}
	}()
	c.Run(ctx, func(_ context.Context, m client.Message) error {
		mu.Lock()
		got[string(m.Value)]++
		mu.Unlock()
		return nil
	})
	for v := range want {
		if got[v] == 0 {
			t.Fatalf("record %s was acknowledged but never consumed", v)
		}
	}
	return got
}

func TestClusterSurvivesControllerFailure(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	tc := startCluster(t, 3)
	admin := client.NewAdmin(tc.list)
	defer admin.Close()
	ctx := context.Background()

	var firstEpoch uint64
	var controller int32
	waitFor(t, "controller and offsets topic", 30*time.Second, func() bool {
		md, err := admin.Metadata(ctx)
		if err != nil || len(md.Brokers) < 3 {
			return false
		}
		for _, tm := range md.Topics {
			if tm.Name == metadata.OffsetsTopic {
				firstEpoch, controller = md.ControllerEpoch, md.ControllerId
				return true
			}
		}
		return false
	})
	if err := admin.CreateTopic(ctx, "orders", 3, 3); err != nil {
		t.Fatal(err)
	}

	acked := produce(t, tc.list, "orders", 0, 300)
	consumeAll(t, tc.list, "g1", "orders", acked, 30*time.Second)

	// Kill the active controller, which is also the coordinator and leads
	// some partitions.
	tc.stop(controller)
	survivor := tc.addrs[(controller+1)%3]
	admin2 := client.NewAdmin(survivor)
	defer admin2.Close()
	waitFor(t, "new controller", 30*time.Second, func() bool {
		md, err := admin2.Metadata(ctx)
		return err == nil && md.ControllerId != controller && md.ControllerEpoch > firstEpoch
	})

	var list string
	for id, a := range tc.addrs {
		if id != controller {
			if list != "" {
				list += ","
			}
			list += a
		}
	}
	more := produce(t, list, "orders", 300, 300)
	for v := range more {
		acked[v] = true
	}

	// Every acknowledged record is still in the log.
	inLog := map[string]bool{}
	for p := int32(0); p < 3; p++ {
		waitFor(t, "partition leader", 15*time.Second, func() bool {
			admin2.Cluster.Refresh(ctx)
			_, err := admin2.Cluster.Leader(ctx, "orders", p)
			return err == nil
		})
		err := admin2.ReadPartition(ctx, "orders", p, func(r *pb.Record) { inLog[string(r.Value)] = true })
		if err != nil {
			t.Fatal(err)
		}
	}
	for v := range acked {
		if !inLog[v] {
			t.Fatalf("acknowledged record %s lost after controller failover", v)
		}
	}

	// The group resumes from its committed offsets on the new coordinator:
	// it must see the new records, and must not re-read most old ones.
	got := consumeAll(t, list, "g1", "orders", more, 30*time.Second)
	old := 0
	for v := range got {
		if !more[v] {
			old++
		}
	}
	if old > 150 {
		t.Fatalf("group re-read %d old records; committed offsets were not restored", old)
	}
}
