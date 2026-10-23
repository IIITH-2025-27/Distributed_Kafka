// Command kafkactl is the admin CLI: create topics, describe the cluster and
// groups, and inject network faults into brokers.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/client"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/rpc"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

const usage = `usage: kafkactl <command> [flags]

commands:
  create-topic --name T [--partitions 6] [--rf 3]
  describe     [--topic T]               cluster, controller and partition leaders
  controller                             print the active controller's broker id
  leader       --topic T --partition P   print a partition's leader broker id
  group        --group G                 members, ownership, ownerGen, committed offsets
  lag          --group G --topic T       total lag of a group
  isolate      --broker ADDR             simulate a network partition on a broker
  heal         --broker ADDR             remove all injected faults
  delay        --broker ADDR --ms N      add latency to every RPC on a broker

common flags:
  --brokers    bootstrap list (default 127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094)
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	brokers := fs.String("brokers", "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094", "bootstrap brokers")
	name := fs.String("name", "", "topic name")
	topic := fs.String("topic", "", "topic")
	partitions := fs.Int("partitions", 6, "partitions")
	partition := fs.Int("partition", 0, "partition")
	rf := fs.Int("rf", 3, "replication factor")
	group := fs.String("group", "", "consumer group")
	brokerAddr := fs.String("broker", "", "broker address")
	ms := fs.Int("ms", 0, "milliseconds")
	fs.Parse(os.Args[2:])

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin := client.NewAdmin(*brokers)
	defer admin.Close()

	var err error
	switch cmd {
	case "create-topic":
		err = admin.CreateTopic(ctx, *name, int32(*partitions), int32(*rf))
		var ce *rpc.CodeError
		if errors.As(err, &ce) && ce.Code == pb.ErrorCode_TOPIC_ALREADY_EXISTS {
			fmt.Printf("topic %q already exists\n", *name)
			err = nil
		} else if err == nil {
			fmt.Printf("created topic %q (%d partitions, rf %d)\n", *name, *partitions, *rf)
		}
	case "describe":
		err = describe(ctx, admin, *topic)
	case "controller":
		var md *pb.MetadataResponse
		if md, err = admin.Metadata(ctx); err == nil {
			fmt.Println(md.ControllerId)
		}
	case "leader":
		var md *pb.MetadataResponse
		if md, err = admin.Metadata(ctx); err == nil {
			err = fmt.Errorf("unknown partition")
			for _, t := range md.Topics {
				if t.Name == *topic && *partition < len(t.Partitions) {
					fmt.Println(t.Partitions[*partition].Leader)
					err = nil
				}
			}
		}
	case "group":
		err = describeGroup(ctx, admin, *group)
	case "lag":
		err = lag(ctx, admin, *group, *topic)
	case "isolate":
		err = admin.SetFaults(ctx, *brokerAddr, true, 0, 0)
		if err == nil {
			fmt.Printf("broker %s isolated\n", *brokerAddr)
		}
	case "heal":
		err = admin.SetFaults(ctx, *brokerAddr, false, 0, 0)
		if err == nil {
			fmt.Printf("broker %s healed\n", *brokerAddr)
		}
	case "delay":
		err = admin.SetFaults(ctx, *brokerAddr, false, time.Duration(*ms)*time.Millisecond, 0)
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "kafkactl:", err)
		os.Exit(1)
	}
}

func ints(xs []int32) string {
	s := make([]string, len(xs))
	for i, x := range xs {
		s[i] = fmt.Sprint(x)
	}
	return "[" + strings.Join(s, ",") + "]"
}

func describe(ctx context.Context, admin *client.Admin, topic string) error {
	md, err := admin.Metadata(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("controller: broker %d (epoch %d)\n", md.ControllerId, md.ControllerEpoch)
	fmt.Println("brokers:")
	sort.Slice(md.Brokers, func(i, j int) bool { return md.Brokers[i].Id < md.Brokers[j].Id })
	for _, b := range md.Brokers {
		fmt.Printf("  %d  %s\n", b.Id, b.Addr)
	}
	sort.Slice(md.Topics, func(i, j int) bool { return md.Topics[i].Name < md.Topics[j].Name })
	for _, t := range md.Topics {
		if topic != "" && t.Name != topic {
			continue
		}
		fmt.Printf("topic %s\n", t.Name)
		for _, p := range t.Partitions {
			fmt.Printf("  p%-3d leader=%-3d epoch=%-3d replicas=%-10s isr=%s\n",
				p.Partition, p.Leader, p.LeaderEpoch, ints(p.Replicas), ints(p.Isr))
		}
	}
	return nil
}

func describeGroup(ctx context.Context, admin *client.Admin, group string) error {
	g, err := admin.DescribeGroup(ctx, group)
	if err != nil {
		return err
	}
	fmt.Printf("group %s  state=%s  generation=%d  controller_epoch=%d\n", group, g.State, g.Generation, g.ControllerEpoch)
	if g.LastRebalanceCompletedMs > 0 {
		fmt.Printf("last rebalance: %s (took %d ms)\n", g.LastRebalanceReason,
			g.LastRebalanceCompletedMs-g.LastRebalanceDetectedMs)
	}
	fmt.Printf("members (%d):\n", len(g.Members))
	for _, m := range g.Members {
		n := 0
		for _, o := range g.Ownership {
			if o.MemberId == m.MemberId {
				n++
			}
		}
		fmt.Printf("  %s  partitions=%d\n", m.MemberId, n)
	}
	fmt.Println("ownership:")
	for _, o := range g.Ownership {
		owner := o.MemberId
		if owner == "" {
			owner = "(none)"
		}
		fmt.Printf("  %s-%-3d owner=%-22s ownerGen=%-4d committed=%d\n", o.Topic, o.Partition, owner, o.OwnerGen, o.CommittedOffset)
	}
	return nil
}

func lag(ctx context.Context, admin *client.Admin, group, topic string) error {
	g, err := admin.DescribeGroup(ctx, group)
	if err != nil {
		return err
	}
	n, err := admin.Cluster.Partitions(ctx, topic)
	if err != nil {
		return err
	}
	committed := map[int32]int64{}
	for _, o := range g.Ownership {
		if o.Topic == topic {
			committed[o.Partition] = o.CommittedOffset
		}
	}
	var total int64
	for p := int32(0); p < n; p++ {
		hw, err := admin.HighWatermark(ctx, topic, p)
		if err != nil {
			return err
		}
		c := committed[p]
		if c < 0 {
			c = 0
		}
		if hw > c {
			total += hw - c
		}
	}
	fmt.Println(total)
	return nil
}
