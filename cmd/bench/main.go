// Command bench runs one rebalance experiment and appends a row to a CSV
// file (FR-30):
//
//   - rebalance time: from the coordinator detecting the membership change to
//     every partition being assigned and fetched again by its new owner
//   - backlog drain rate: records/s of lag reduction after the rebalance
//   - duplicate count and gap check, via the verifier
//
// It needs a running cluster and the consumer binary.
package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/IIITH-2025-27/Distributed_Kafka/internal/client"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/metrics"
	"github.com/IIITH-2025-27/Distributed_Kafka/internal/verify"
	pb "github.com/IIITH-2025-27/Distributed_Kafka/proto/kafkapb"
)

type options struct {
	brokers      string
	consumers    int
	failure      string
	backlog      int
	partitions   int
	processDelay time.Duration
	session      time.Duration
	maxUnacked   int
	consumerBin  string
	outDir       string
	results      string
	drainTimeout time.Duration
}

type proc struct {
	name   string
	cmd    *exec.Cmd
	events string
	out    string
}

func main() {
	var o options
	flag.StringVar(&o.brokers, "brokers", "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094", "bootstrap brokers")
	flag.IntVar(&o.consumers, "consumers", 3, "consumers in the group before the failure")
	flag.StringVar(&o.failure, "failure", "crash", "join | leave | crash | pause")
	flag.IntVar(&o.backlog, "backlog", 30000, "records produced before consumers start")
	flag.IntVar(&o.partitions, "partitions", 6, "topic partitions")
	flag.DurationVar(&o.processDelay, "process-delay", 500*time.Microsecond, "per-record processing time")
	flag.DurationVar(&o.session, "session-timeout", 3*time.Second, "consumer session timeout")
	flag.IntVar(&o.maxUnacked, "max-unacked", 100, "max.unacked per partition")
	flag.StringVar(&o.consumerBin, "consumer-bin", "bin/consumer", "consumer binary")
	flag.StringVar(&o.outDir, "out-dir", "", "directory for raw run data (default experiments/raw/<run>)")
	flag.StringVar(&o.results, "results", "experiments/results.csv", "CSV file to append the result row to")
	flag.DurationVar(&o.drainTimeout, "drain-timeout", 3*time.Minute, "give up waiting for lag to reach zero")
	flag.Parse()

	if err := run(o); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func logf(format string, args ...interface{}) {
	fmt.Printf("[%s] %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, args...))
}

func run(o options) error {
	if o.failure != "join" && o.failure != "leave" && o.failure != "crash" && o.failure != "pause" {
		return fmt.Errorf("unknown failure type %q", o.failure)
	}
	if o.failure != "join" && o.consumers < 2 {
		return fmt.Errorf("%s needs at least 2 consumers so someone is left to drain the backlog", o.failure)
	}
	runID := fmt.Sprintf("%s-c%d-%d", o.failure, o.consumers, time.Now().Unix())
	topic := "bench-" + runID
	group := "bench-group-" + runID
	if o.outDir == "" {
		o.outDir = filepath.Join("experiments", "raw", runID)
	}
	if err := os.MkdirAll(o.outDir, 0o755); err != nil {
		return err
	}
	ctx := context.Background()
	admin := client.NewAdmin(o.brokers)
	defer admin.Close()

	logf("run %s: creating topic %s", runID, topic)
	if err := admin.CreateTopic(ctx, topic, int32(o.partitions), 3); err != nil {
		return err
	}
	produced, err := produceBacklog(ctx, o, topic)
	if err != nil {
		return err
	}
	logf("backlog of %d records produced", len(produced))

	var procs []*proc
	var paused *proc
	defer func() {
		if paused != nil {
			paused.cmd.Process.Signal(syscall.SIGCONT)
		}
		for _, p := range procs {
			if p.cmd.ProcessState == nil {
				p.cmd.Process.Signal(syscall.SIGTERM)
			}
		}
	}()
	for i := 0; i < o.consumers; i++ {
		p, err := startConsumer(o, topic, group, i)
		if err != nil {
			return err
		}
		procs = append(procs, p)
	}
	logf("started %d consumers, waiting for a stable group", o.consumers)
	before, err := waitStable(ctx, admin, group, o.consumers, 0, 60*time.Second)
	if err != nil {
		return err
	}
	time.Sleep(1500 * time.Millisecond) // let consumption get going

	tFail := time.Now()
	survivors := procs
	switch o.failure {
	case "join":
		p, err := startConsumer(o, topic, group, len(procs))
		if err != nil {
			return err
		}
		procs = append(procs, p)
		survivors = procs
		logf("FAILURE: consumer %s joined", p.name)
	case "leave":
		procs[0].cmd.Process.Signal(syscall.SIGTERM)
		survivors = procs[1:]
		logf("FAILURE: consumer %s left gracefully (SIGTERM)", procs[0].name)
	case "crash":
		procs[0].cmd.Process.Signal(syscall.SIGKILL)
		survivors = procs[1:]
		logf("FAILURE: consumer %s crashed (SIGKILL)", procs[0].name)
	case "pause":
		// A frozen process (GC pause, VM stall): it stops heartbeating but is
		// not dead, so the coordinator only notices via the session timeout.
		procs[0].cmd.Process.Signal(syscall.SIGSTOP)
		paused = procs[0]
		survivors = procs[1:]
		logf("FAILURE: consumer %s paused (SIGSTOP)", procs[0].name)
	}
	expectMembers := len(survivors)
	after, err := waitStable(ctx, admin, group, expectMembers, before.Generation, 60*time.Second)
	if err != nil {
		return err
	}
	detected := time.UnixMilli(after.LastRebalanceDetectedMs)
	completed := time.UnixMilli(after.LastRebalanceCompletedMs)
	logf("coordinator: rebalance %q generation %d -> %d, took %d ms", after.LastRebalanceReason,
		before.Generation, after.Generation, completed.Sub(detected).Milliseconds())

	fetchAll, err := waitFetching(after, survivors, 30*time.Second)
	if err != nil {
		return err
	}
	rebalanceMs := fetchAll.Sub(detected).Milliseconds()
	fromFailMs := fetchAll.Sub(tFail).Milliseconds()
	logf("all partitions fetching again: rebalance time %d ms (from detection), %d ms (from failure)", rebalanceMs, fromFailMs)

	drainRate, drainSecs, err := measureDrain(ctx, admin, group, topic, int32(o.partitions), fetchAll, o.drainTimeout)
	if err != nil {
		return err
	}
	logf("backlog drained in %.2fs at %.0f records/s", drainSecs, drainRate)

	if paused != nil {
		// Wake the zombie: it finishes what it was processing and its
		// commits are rejected (ERR_FENCED); then stop it.
		paused.cmd.Process.Signal(syscall.SIGCONT)
		time.Sleep(2 * time.Second)
		paused.cmd.Process.Signal(syscall.SIGTERM)
		paused = nil
	}
	for _, p := range survivors {
		p.cmd.Process.Signal(syscall.SIGTERM)
	}
	for _, p := range procs {
		p.cmd.Wait()
	}
	var outs []string
	for _, p := range procs {
		outs = append(outs, p.out)
	}
	consumed, err := verify.ReadJSONL[verify.Consumed](outs)
	if err != nil {
		return err
	}
	rep := verify.Verify(produced, consumed, nil)
	logf("verifier: consumed=%d unique=%d duplicates=%d gaps=%d", rep.Consumed, rep.Unique, rep.Duplicates, rep.Gaps)

	return appendResult(o.results, []string{
		time.Now().Format(time.RFC3339), o.failure, strconv.Itoa(o.consumers), strconv.Itoa(expectMembers),
		strconv.FormatInt(o.session.Milliseconds(), 10), strconv.Itoa(o.maxUnacked), strconv.Itoa(o.backlog),
		strconv.FormatInt(completed.Sub(detected).Milliseconds(), 10),
		strconv.FormatInt(rebalanceMs, 10), strconv.FormatInt(fromFailMs, 10),
		fmt.Sprintf("%.1f", drainRate), fmt.Sprintf("%.2f", drainSecs),
		strconv.Itoa(rep.Duplicates), strconv.Itoa(rep.Gaps),
	})
}

func produceBacklog(ctx context.Context, o options, topic string) ([]verify.Produced, error) {
	p := client.NewProducer(client.ProducerConfig{Brokers: o.brokers, Acks: -1})
	defer p.Close()
	out := make([]verify.Produced, 0, o.backlog)
	results := make(chan verify.Produced, 1024)
	errs := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		for r := range results {
			out = append(out, r)
		}
		close(done)
	}()
	for i := 0; i < o.backlog; i++ {
		key := []byte(fmt.Sprintf("key-%d", i%500))
		val := fmt.Sprintf("bench-%d", i)
		k := string(key)
		err := p.Send(ctx, topic, key, []byte(val), func(md client.RecordMetadata, err error) {
			if err != nil {
				select {
				case errs <- err:
				default:
				}
				return
			}
			results <- verify.Produced{Partition: md.Partition, Offset: md.Offset, Key: k, Value: val}
		})
		if err != nil {
			return nil, err
		}
	}
	p.Flush()
	close(results)
	<-done
	select {
	case err := <-errs:
		return nil, fmt.Errorf("produce: %w", err)
	default:
	}
	return out, nil
}

func startConsumer(o options, topic, group string, i int) (*proc, error) {
	name := fmt.Sprintf("consumer-%d", i)
	p := &proc{
		name:   name,
		events: filepath.Join(o.outDir, name+".events.jsonl"),
		out:    filepath.Join(o.outDir, name+".consumed.jsonl"),
	}
	logFile, err := os.Create(filepath.Join(o.outDir, name+".log"))
	if err != nil {
		return nil, err
	}
	p.cmd = exec.Command(o.consumerBin,
		"--brokers", o.brokers, "--group", group, "--topic", topic, "--name", name,
		"--out", p.out, "--events", p.events,
		"--session-timeout", o.session.String(), "--max-unacked", strconv.Itoa(o.maxUnacked),
		"--process-delay", o.processDelay.String(),
	)
	p.cmd.Stdout = logFile
	p.cmd.Stderr = logFile
	if err := p.cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", o.consumerBin, err)
	}
	return p, nil
}

// waitStable waits for a Stable group with the given member count and a
// generation newer than afterGen.
func waitStable(ctx context.Context, admin *client.Admin, group string, members int, afterGen int32, timeout time.Duration) (*pb.DescribeGroupResponse, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		g, err := admin.DescribeGroup(ctx, group)
		if err == nil && g.State == "Stable" && len(g.Members) == members && g.Generation > afterGen {
			owned := 0
			for _, o := range g.Ownership {
				if o.MemberId != "" {
					owned++
				}
			}
			if owned > 0 {
				return g, nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, fmt.Errorf("group %s did not reach %d stable members", group, members)
}

// waitFetching returns the time by which every partition's owner in the new
// generation had fetched from it, using the consumers' event logs.
func waitFetching(g *pb.DescribeGroupResponse, procs []*proc, timeout time.Duration) (time.Time, error) {
	want := map[string]bool{}
	for _, o := range g.Ownership {
		if o.MemberId != "" {
			want[fmt.Sprintf("%s/%d", o.Topic, o.Partition)] = true
		}
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var latest int64
		found := map[string]bool{}
		for _, p := range procs {
			for _, e := range readEvents(p.events) {
				if e.Type() != "fetching" || int32(e.Int("generation")) != g.Generation {
					continue
				}
				k := fmt.Sprintf("%s/%d", e.Str("topic"), e.Int("partition"))
				if want[k] {
					found[k] = true
					if e.TS() > latest {
						latest = e.TS()
					}
				}
			}
		}
		if len(found) == len(want) {
			return time.UnixMilli(latest), nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return time.Time{}, fmt.Errorf("not every partition started fetching in generation %d", g.Generation)
}

func readEvents(path string) []metrics.Event {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var out []metrics.Event
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var e metrics.Event
		if json.Unmarshal(sc.Bytes(), &e) == nil {
			out = append(out, e)
		}
	}
	return out
}

// measureDrain samples total group lag until it reaches zero and returns the
// average drain rate from the end of the rebalance.
func measureDrain(ctx context.Context, admin *client.Admin, group, topic string, partitions int32, from time.Time, timeout time.Duration) (float64, float64, error) {
	lagNow := func() (int64, error) {
		g, err := admin.DescribeGroup(ctx, group)
		if err != nil {
			return 0, err
		}
		committed := map[int32]int64{}
		for _, o := range g.Ownership {
			if o.Topic == topic {
				committed[o.Partition] = o.CommittedOffset
			}
		}
		var total int64
		for p := int32(0); p < partitions; p++ {
			hw, err := admin.HighWatermark(ctx, topic, p)
			if err != nil {
				return 0, err
			}
			c := committed[p]
			if c < 0 {
				c = 0
			}
			if hw > c {
				total += hw - c
			}
		}
		return total, nil
	}
	start, err := lagNow()
	if err != nil {
		return 0, 0, err
	}
	logf("lag after rebalance: %d records", start)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		l, err := lagNow()
		if err == nil && l == 0 {
			secs := time.Since(from).Seconds()
			if secs <= 0 {
				return 0, 0, nil
			}
			return float64(start) / secs, secs, nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return 0, 0, fmt.Errorf("lag did not reach zero within %v", timeout)
}

var header = []string{
	"timestamp", "failure", "consumers_before", "consumers_after", "session_timeout_ms", "max_unacked", "backlog",
	"coordinator_rebalance_ms", "rebalance_ms", "rebalance_from_failure_ms",
	"drain_rate_rps", "drain_seconds", "duplicates", "gaps",
}

func appendResult(path string, row []string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	_, statErr := os.Stat(path)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if os.IsNotExist(statErr) {
		w.Write(header)
	}
	w.Write(row)
	w.Flush()
	logf("result appended to %s", path)
	return w.Error()
}
