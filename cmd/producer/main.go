// Command producer is a load generator. It writes every acknowledged record
// to a JSONL file so the verifier can check for gaps and lost records.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/client"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/logging"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/verify"
)

func main() {
	brokers := flag.String("brokers", "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094", "bootstrap brokers")
	topic := flag.String("topic", "events", "topic")
	count := flag.Int("count", 10000, "records to send (0 = until interrupted)")
	rate := flag.Int("rate", 0, "records per second (0 = as fast as possible)")
	keys := flag.Int("keys", 100, "number of distinct keys (0 = no key, round-robin)")
	valueSize := flag.Int("value-size", 64, "approximate value size in bytes")
	acks := flag.Int("acks", -1, "-1 = all in-sync replicas, 1 = leader only")
	batch := flag.Int("batch", 200, "max records per request")
	out := flag.String("out", "", "write acknowledged records here (JSONL)")
	id := flag.String("id", "p1", "producer id, embedded in each value")
	flag.Parse()

	log := logging.New("producer", "info")
	p := client.NewProducer(client.ProducerConfig{Brokers: *brokers, Acks: int32(*acks), BatchSize: *batch, Logger: log})

	var mu sync.Mutex
	var w *bufio.Writer
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer f.Close()
		w = bufio.NewWriterSize(f, 1<<20)
	}

	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; cancel() }()

	var acked, failed atomic.Int64
	padding := ""
	if *valueSize > 32 {
		padding = fmt.Sprintf("%0*d", *valueSize-32, 0)
	}
	start := time.Now()
	sent := 0
	for i := 0; *count == 0 || i < *count; i++ {
		if ctx.Err() != nil {
			break
		}
		if *rate > 0 {
			due := start.Add(time.Duration(i) * time.Second / time.Duration(*rate))
			if d := time.Until(due); d > 0 {
				time.Sleep(d)
			}
		}
		var key []byte
		if *keys > 0 {
			key = []byte(fmt.Sprintf("key-%d", i%*keys))
		}
		value := fmt.Sprintf("%s-%d-%s", *id, i, padding)
		k, v := string(key), value
		err := p.Send(ctx, *topic, key, []byte(value), func(md client.RecordMetadata, err error) {
			if err != nil {
				failed.Add(1)
				return
			}
			acked.Add(1)
			if w != nil {
				b, _ := json.Marshal(verify.Produced{Partition: md.Partition, Offset: md.Offset, Key: k, Value: v})
				mu.Lock()
				w.Write(b)
				w.WriteByte('\n')
				mu.Unlock()
			}
		})
		if err != nil {
			if ctx.Err() == nil {
				fmt.Fprintln(os.Stderr, "send:", err)
			}
			break
		}
		sent++
		if sent%50000 == 0 {
			log.Info("progress", "sent", sent, "acked", acked.Load())
		}
	}
	p.Flush()
	elapsed := time.Since(start)
	p.Close()
	if w != nil {
		mu.Lock()
		w.Flush()
		mu.Unlock()
	}
	summary := map[string]interface{}{
		"sent": sent, "acked": acked.Load(), "failed": failed.Load(),
		"elapsed_s":           elapsed.Seconds(),
		"throughput_msgs_s":   float64(acked.Load()) / elapsed.Seconds(),
		"backpressure_events": p.Throttled.Load(),
		"duplicate_acks":      p.Duplicates.Load(),
	}
	b, _ := json.MarshalIndent(summary, "", "  ")
	fmt.Println(string(b))
	if failed.Load() > 0 {
		os.Exit(2)
	}
}
