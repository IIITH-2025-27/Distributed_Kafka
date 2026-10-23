// Command broker runs one broker of the cluster.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/broker"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/config"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/logging"
)

func main() {
	cfgPath := flag.String("config", "configs/broker-0.yaml", "broker YAML config")
	level := flag.String("log-level", "info", "debug | info | warn | error")
	appendDelay := flag.Duration("append-delay", -1, "override replication.append_delay (simulated slow disk)")
	queueSize := flag.Int("append-queue-size", 0, "override replication.append_queue_size")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *appendDelay >= 0 {
		cfg.Replication.AppendDelay = *appendDelay
	}
	if *queueSize > 0 {
		cfg.Replication.AppendQueueSize = *queueSize
	}
	log := logging.New(fmt.Sprintf("broker-%d", cfg.Broker.ID), *level)

	b, err := broker.New(cfg, log)
	if err != nil {
		log.Error("init failed", "err", err)
		os.Exit(1)
	}
	if err := b.Start(); err != nil {
		log.Error("start failed", "err", err)
		os.Exit(1)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	b.Stop()
}
