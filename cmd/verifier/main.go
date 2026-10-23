// Command verifier compares produced and consumed records (FR-31). It reports
// gaps (must be zero), duplicate deliveries, and acknowledged records missing
// from the log. It exits 1 when the check fails.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/client"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/verify"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

func expand(patterns string) []string {
	var out []string
	for _, p := range strings.Split(patterns, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		matches, err := filepath.Glob(p)
		if err != nil || len(matches) == 0 {
			out = append(out, p)
			continue
		}
		out = append(out, matches...)
	}
	return out
}

func main() {
	produced := flag.String("produced", "", "producer output files (comma-separated, globs allowed)")
	consumed := flag.String("consumed", "", "consumer output files (comma-separated, globs allowed)")
	brokers := flag.String("brokers", "", "if set, also check committed offsets and the log itself")
	group := flag.String("group", "", "consumer group whose committed offsets must all be processed")
	topic := flag.String("topic", "events", "topic")
	checkLog := flag.Bool("check-log", false, "read the topic back and confirm every acked record is present")
	flag.Parse()

	prod, err := verify.ReadJSONL[verify.Produced](expand(*produced))
	if err != nil {
		fail(err)
	}
	cons, err := verify.ReadJSONL[verify.Consumed](expand(*consumed))
	if err != nil {
		fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	committed := map[int32]int64{}
	var admin *client.Admin
	if *brokers != "" {
		admin = client.NewAdmin(*brokers)
		defer admin.Close()
		if *group != "" {
			g, err := admin.DescribeGroup(ctx, *group)
			if err != nil {
				fail(err)
			}
			for _, o := range g.Ownership {
				if o.Topic == *topic && o.CommittedOffset > 0 {
					committed[o.Partition] = o.CommittedOffset
				}
			}
		}
	}
	report := verify.Verify(prod, cons, committed)

	if *checkLog {
		if admin == nil {
			fail(fmt.Errorf("--check-log needs --brokers"))
		}
		n, err := admin.Cluster.Partitions(ctx, *topic)
		if err != nil {
			fail(err)
		}
		log := map[verify.PO]string{}
		for p := int32(0); p < n; p++ {
			err := admin.ReadPartition(ctx, *topic, p, func(r *pb.Record) {
				log[verify.PO{Partition: p, Offset: r.Offset}] = string(r.Value)
			})
			if err != nil {
				fail(fmt.Errorf("read partition %d: %w", p, err))
			}
		}
		verify.CheckLog(prod, log, &report)
	}

	b, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(b))
	if !report.OK {
		os.Exit(1)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "verifier:", err)
	os.Exit(2)
}
