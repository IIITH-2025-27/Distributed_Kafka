// Command consumer is a consumer-group member. It writes every processed
// record to a JSONL file (one write per record, so the file is accurate even
// after kill -9) and supports the crash-between-process-and-commit fault.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/client"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/logging"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/verify"
)

func main() {
	brokers := flag.String("brokers", "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094", "bootstrap brokers")
	group := flag.String("group", "g1", "consumer group")
	topics := flag.String("topic", "events", "comma-separated topics")
	name := flag.String("name", "", "label used in logs")
	out := flag.String("out", "", "write processed records here (JSONL)")
	events := flag.String("events", "", "write lifecycle events here (JSONL)")
	session := flag.Duration("session-timeout", 3*time.Second, "group session timeout")
	heartbeat := flag.Duration("heartbeat", 500*time.Millisecond, "heartbeat interval")
	maxUnacked := flag.Int("max-unacked", 100, "max delivered-but-uncommitted records per partition")
	queue := flag.Int("queue", 500, "bounded fetcher -> processor queue size")
	commitInterval := flag.Duration("commit-interval", 200*time.Millisecond, "commit interval")
	commitEvery := flag.Int("commit-every", 50, "also commit after this many records")
	processDelay := flag.Duration("process-delay", 0, "simulated processing time per record")
	assignor := flag.String("assignor", "sticky", "range | roundrobin | sticky")
	reset := flag.String("offset-reset", "earliest", "earliest | latest")
	crash := flag.Int("crash-after-process", envInt("CRASH_AFTER_PROCESS"), "exit after processing N records, before committing them")
	maxRecords := flag.Int64("max-records", 0, "stop after processing this many records (0 = run until interrupted)")
	flag.Parse()

	label := *name
	if label == "" {
		label = fmt.Sprintf("consumer-%d", os.Getpid())
	}
	log := logging.New(label, "info")
	ev, err := metrics.OpenEventLog(*events)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer ev.Close()

	var outFile *os.File
	if *out != "" {
		outFile, err = os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer outFile.Close()
	}

	c := client.NewConsumer(client.ConsumerConfig{
		Brokers: *brokers, GroupID: *group, Topics: strings.Split(*topics, ","),
		SessionTimeout: *session, HeartbeatInterval: *heartbeat, MaxUnacked: *maxUnacked, QueueSize: *queue,
		CommitInterval: *commitInterval, CommitEvery: *commitEvery, Assignor: *assignor,
		AutoOffsetReset: *reset, CrashAfterProcess: *crash, Events: ev, Logger: log,
	})

	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Info("shutting down: committing and leaving the group")
		cancel()
	}()

	var processed int64
	handler := func(ctx context.Context, m client.Message) error {
		if *processDelay > 0 {
			time.Sleep(*processDelay)
		}
		if outFile != nil {
			b, _ := json.Marshal(verify.Consumed{
				Topic: m.Topic, Partition: m.Partition, Offset: m.Offset, Key: string(m.Key), Value: string(m.Value),
				Member: m.MemberID, Generation: m.Generation,
			})
			b = append(b, '\n')
			if _, err := outFile.Write(b); err != nil {
				return err
			}
		}
		processed++
		if *maxRecords > 0 && processed >= *maxRecords {
			cancel()
		}
		return nil
	}
	if err := c.Run(ctx, handler); err != nil {
		log.Error("consumer stopped", "err", err)
		os.Exit(1)
	}
	log.Info("consumer exited", "processed", c.Processed())
}

func envInt(name string) int {
	v, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		return 0
	}
	return v
}
