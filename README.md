# Distributed Event Log with Dynamic Consumer Rebalancing

Project 49: a Kafka-inspired distributed event log written in Go. Topics are split into partitions,
each partition is replicated to 3 brokers and stored on disk, and consumer groups share the work of
reading a topic. When consumers join, leave or crash, the group coordinator rebalances partitions.
Every partition carries an **ownership generation** (`ownerGen`), so offset commits from stale
owners are rejected with `ERR_FENCED`. Bounded queues and backpressure keep memory fixed. Delivery
is **at-least-once**: no committed event is ever skipped, and the duplicates this allows are
measured. The controller itself is fault tolerant: the brokers run a **Raft quorum**, and a new
controller restores all cluster and group state from the replicated metadata log.

Project proposal: [docs/proposal.pdf](docs/proposal.pdf). Full requirements: [docs/REQUIREMENTS.md](docs/REQUIREMENTS.md).

---

## Architecture

```
                 Producers (bin/producer)                 Consumer group "g1" (bin/consumer)
                 key -> hash -> partition                  c1        c2        c3
                         |                                  |  Join / Heartbeat / Leave /
                         | Produce (acks=all)               |  CommitOffset(ownerGen)
                         | Fetch                            |  Fetch (up to high watermark)
                         v                                  v
  +-------------------------------------------------------------------------------------------+
  |  Broker 0 (Raft leader)          |  Broker 1                     |  Broker 2               |
  |  +-----------------------------+ |                               |                         |
  |  | Controller                  | |                               |                         |
  |  |  broker liveness, leader    | |                               |                         |
  |  |  election from ISR, epochs  | |                               |                         |
  |  | Group coordinator           | |                               |                         |
  |  |  rebalance, ownerGen fencing| |                               |                         |
  |  +-----------------------------+ |                               |                         |
  |  Partitions: P0 (leader) P3 ...  |  P1 (leader) P0 (follower)... |  P2 (leader) ...        |
  |  segment files + index + CRC32   |  ReplicaFetch from leaders    |  ReplicaFetch           |
  |  bounded append queue            |                               |                         |
  |  __consumer_offsets (replicated) |                               |                         |
  +----------------+-----------------+---------------+---------------+------------+------------+
                   |              Raft metadata log (brokers, topics, leaders,    |
                   +------------- ISR, groups, ownerGen) replicated on all 3 -----+
```

- **Data path:** a producer sends each record to the partition leader. The leader appends it to its
  on-disk log, and followers copy it with `ReplicaFetch`. The record is acknowledged and becomes
  visible to consumers (high watermark) only once every ISR member has it.
- **Control path:** the brokers run a Raft quorum. The Raft leader acts as the controller and the
  group coordinator. All metadata (leaders, leader epochs, ISR, group members, `ownerGen`) goes
  through the Raft log, so a new controller continues from the same state after a failover.
- **Fencing:** every partition in a group has an ownership generation (`ownerGen`) that goes up when
  its owner changes. A commit carrying an old `ownerGen` is rejected with `ERR_FENCED`. Leader
  epochs do the same for an old partition leader.

---

## 1. Folder structure

| Folder | What it contains |
|---|---|
| [proto/](proto/) | `kafka.proto`: the gRPC services and messages (Broker, Controller, GroupCoordinator, Admin). Generated Go code goes to `proto/kafkapb/` (not committed). |
| [cmd/broker/](cmd/broker/) | Broker process. Every broker stores partitions, runs a Raft node, and becomes controller + group coordinator when it is the Raft leader. |
| [cmd/producer/](cmd/producer/) | Load generator. Writes every acknowledged record to a JSONL file for the verifier. |
| [cmd/consumer/](cmd/consumer/) | Consumer-group member with fault flags (`--crash-after-process`, `--process-delay`, `--max-unacked`). |
| [cmd/verifier/](cmd/verifier/) | Compares produced vs consumed records: gaps (must be 0), duplicates, lost acknowledged records. |
| [cmd/kafkactl/](cmd/kafkactl/) | Admin CLI: create topics, describe cluster and groups, show lag, isolate/heal brokers. |
| [cmd/bench/](cmd/bench/) | Experiment runner: measures rebalance time and backlog drain rate, writes a CSV row. |
| [internal/storage/](internal/storage/) | Partition log: segment files, CRC32 records, sparse offset index, torn-tail recovery, leader-epoch cache, retention. |
| [internal/replication/](internal/replication/) | Leader/follower replica: bounded append queue, ISR, high watermark, `acks=all`, follower fetch and divergent-log truncation. |
| [internal/metadata/](internal/metadata/) | Raft state machine (FSM) holding brokers, topics, leaders, ISR, groups and `ownerGen`; `hashicorp/raft` wrapper. |
| [internal/controller/](internal/controller/) | Active controller: broker liveness, leader election from the ISR, AlterISR, topic creation. |
| [internal/coordinator/](internal/coordinator/) | Group coordinator: join/heartbeat/leave, rebalancing, `ownerGen` fencing, offsets in `__consumer_offsets`, restore after failover. |
| [internal/assignor/](internal/assignor/) | Partition assignment strategies: range, round-robin, sticky. |
| [internal/broker/](internal/broker/) | Wires a broker together (gRPC server, replica manager, offsets store, controller election hooks). Contains the in-process cluster integration test. |
| [internal/client/](internal/client/) | Producer, consumer and admin client libraries. |
| [internal/verify/](internal/verify/) | Gap / duplicate / lost-record checks used by the verifier and the bench. |
| [internal/faults/](internal/faults/) | Software fault injection: simulated network isolation (gRPC + Raft), RPC delay and loss. |
| [internal/metrics/](internal/metrics/) | Counters, gauges and timers served as JSON at `/metrics`, plus the JSONL event log. |
| [internal/config/](internal/config/), [internal/logging/](internal/logging/), [internal/rpc/](internal/rpc/) | YAML config loading, JSON logging (`log/slog`), gRPC connection pool and error codes. |
| [docs/](docs/) | Project proposal, the full requirements document, and the final report (LaTeX source in `docs/report/`). |
| [configs/](configs/) | `broker-0..2.yaml`: configuration for the three local brokers. |
| [scripts/](scripts/) | `cluster.sh` (start/stop/kill brokers), one script per demonstration, `run-experiments.sh`, `plot.py`. |
| `experiments/` | Benchmark output: `results.csv`, `summary.csv`, graphs, and raw per-run data under `raw/`. |

---

## 2. Setup

### Requirements
- **Go 1.22 or newer**: https://go.dev/dl/
- **protoc** (Protocol Buffers compiler): `brew install protobuf` on macOS, `apt install protobuf-compiler` on Linux.
- **make**, **bash**, **curl** (standard on macOS and Linux; use WSL2 on Windows).
- Optional: **Python 3** with `pandas` and `matplotlib` for graphs (`pip install pandas matplotlib`).
- Hardware: 4+ cores, 8 GB RAM, about 5 GB free disk. No special servers needed.

### One-time setup
```bash
make tools    # installs protoc-gen-go and protoc-gen-go-grpc into $(go env GOPATH)/bin
              # make sure that directory is on your PATH
make proto    # generates proto/kafkapb/*.go from proto/kafka.proto
make deps     # go mod tidy: downloads modules and writes go.sum
make build    # builds bin/broker, bin/producer, bin/consumer, bin/verifier, bin/kafkactl, bin/bench
```

---

## 3. Running the project

### Start a 3-broker cluster (local processes)
```bash
scripts/cluster.sh start      # brokers on 127.0.0.1:9092, 9093, 9094; Raft on 19092..19094
bin/kafkactl describe         # controller, brokers, partitions, leaders, ISR
```
Logs go to `logs/broker-N.log` and data to `data/broker-N/`. Metrics: `curl http://127.0.0.1:8080/metrics` (8081, 8082 for the other brokers).

### Produce and consume by hand
```bash
bin/kafkactl create-topic --name events --partitions 6 --rf 3
bin/producer --topic events --count 100000 --out /tmp/acked.jsonl          # prints throughput at the end
bin/consumer --group g1 --topic events --name c1 --out /tmp/c1.jsonl &      # start 1..N consumers
bin/consumer --group g1 --topic events --name c2 --out /tmp/c2.jsonl &
bin/kafkactl group --group g1                                              # members, ownerGen, committed offsets
bin/kafkactl lag --group g1 --topic events
bin/verifier --produced /tmp/acked.jsonl --consumed '/tmp/c*.jsonl' --brokers 127.0.0.1:9092 --group g1 --topic events
```

### Run the demonstrations
With the cluster running, each script sets up its own topic and group, prints what happens, and ends
with a verifier report. Raw output goes to `experiments/raw/<demo>-<timestamp>/`.

| # | Script | What it shows |
|---|---|---|
| 1 | `scripts/demo-join.sh` | Consumers 1, 2, 3 join; partitions go 6 → 3/3 → 2/2/2 |
| 2 | `scripts/demo-leave.sh` | Graceful `LeaveGroup`; partitions reassigned in under 1 s |
| 3 | `scripts/demo-crash.sh` | `kill -9` a consumer; session timeout; new owner resumes from the committed offset |
| 4 | `scripts/demo-fencing.sh` | SIGSTOP a consumer past the timeout, SIGCONT it; its commit is rejected (`ERR_FENCED`) |
| 5 | `scripts/demo-duplicates.sh` | Crash between process and commit; uncommitted records redelivered; zero gaps |
| 6 | `scripts/demo-backpressure.sh` | Slow consumer capped at `max.unacked`; fast producers throttled with `ERR_BACKPRESSURE` |
| 7 | `scripts/demo-broker-failover.sh` | Kill a partition leader; new leader from the ISR; no acknowledged record lost |
| 8 | `scripts/demo-controller-failover.sh` | Kill the active controller, then isolate one; new controller, `ownerGen` continues, zombie still fenced |
| 9 | `scripts/run-experiments.sh` | Rebalance time and drain rate across consumer counts and failure types, with graphs |

Fault tools used by the scripts: `scripts/cluster.sh kill|pause|resume|restart <id>`,
`bin/kafkactl isolate|heal|delay --broker <addr>`, consumer `--crash-after-process N` (or the
`CRASH_AFTER_PROCESS=N` environment variable), and broker `--append-delay` / `--append-queue-size`.

### Stop or reset
```bash
scripts/cluster.sh stop       # stop brokers, keep data
scripts/cluster.sh clean      # stop brokers and delete data/ and logs/
```

---

## 4. Testing

### Unit and integration tests
```bash
make test         # all tests, including the 3-broker in-process integration test (about 30-60 s)
make test-short   # unit tests only (skips the integration test)
make test-race    # all tests with the race detector
make vet
```

| Package | What is tested |
|---|---|
| `internal/storage` | Append/read, segment rollover and reopen, torn-tail and corrupt-record recovery, truncation, leader-epoch lookups, size retention, rebuilding a missing index |
| `internal/assignor` | Every strategy assigns each partition exactly once and stays balanced; sticky moves the minimum number of partitions |
| `internal/metadata` | Controller epoch, leader epoch, group generation and `ownerGen` never go backwards; snapshot/restore keeps everything |
| `internal/coordinator` | Fencing after session expiry, fencing with a stale `ownerGen`, **fencing still holds after a coordinator failover**, fast reassignment after a graceful leave |
| `internal/verify` | Duplicate counting, gap detection, committed-offset coverage, lost-record detection |
| `internal/broker` | Real 3-broker cluster with Raft: produce with `acks=all`, consume, **kill the controller**, keep producing, check no acknowledged record is lost and the group resumes from its committed offsets |

### System tests (demonstrations)
Start the cluster, then run the demo scripts in order. Each one prints the group state at every
step and finishes with a verifier JSON report. A demo passes when the report has `"ok": true`,
`"gaps": 0` and, for demos 7 and 8, `"lost_acked": 0`.

### Measurements
```bash
scripts/run-experiments.sh                                   # default: 2,3,4,6 consumers x join,leave,crash x 3 runs
CONSUMERS="2 4" FAILURES="crash" REPEAT=1 scripts/run-experiments.sh   # quick run
```
Writes `experiments/results.csv`, `experiments/summary.csv` and the graphs
`rebalance_time.png`, `rebalance_from_failure.png` and `drain_rate.png`. Throughput is printed by the
producer: `bin/producer --topic events --count 200000`.

---

## 5. Expected results

These are the targets from [docs/REQUIREMENTS.md](docs/REQUIREMENTS.md) and what each test or demo should show.

| Area | Expected result |
|---|---|
| Throughput | At least **10,000 messages/s** on localhost with 3 brokers and `acks=all` (`throughput_msgs_s` in the producer summary) |
| Rebalance after a crash | Under **2 × session timeout** from the failure (under 6 s with the default 3 s timeout): about one session timeout to detect, then well under 1 s to reassign |
| Rebalance after a graceful leave | Under **1 s**, since no timeout is involved; usually a few hundred ms (one heartbeat interval plus the commit) |
| Join | 6 partitions spread evenly: 6, then 3/3, then 2/2/2 |
| Gaps | **0 in every experiment.** No committed event is ever skipped |
| Duplicates | 0 after a join or graceful leave. Greater than 0 only after a crash or a fenced zombie, equal to the records processed after the last commit (demo 5 shows a few hundred) |
| Fencing | The paused consumer's commit is rejected with `ERR_FENCED`; `fenced_commits` goes up on the controller's `/metrics` |
| Backpressure | In-flight deliveries per partition never exceed `max.unacked` (20 in demo 6); producers report `backpressure_events > 0` and keep going with backoff instead of failing |
| Broker failure | A new leader from the ISR with a higher leader epoch within about 3 s (broker session timeout); `lost_acked: 0` |
| Controller failure | A new controller with a higher epoch within **5 s**; group generation and `ownerGen` continue from their old values; the zombie's commit is still rejected; `lost_acked: 0`, `gaps: 0` |
| Isolated controller | The isolated broker logs `no longer the active controller`; the other two brokers elect a new controller; after `heal` the isolated broker rejoins as a follower |
| Graphs | Rebalance time is roughly flat as consumers grow (crash dominated by the session timeout, leave and join well under 1 s). Drain rate grows with the number of consumers until it is limited by partitions (6) or broker throughput |

---

## 6. Measured results

From `scripts/run-experiments.sh` (3 brokers, 6 partitions, session timeout 3 s, backlog of 30,000
records, 3 runs per row, averages shown). Full data: [experiments/summary.csv](experiments/summary.csv)
and [experiments/results.csv](experiments/results.csv).

| Failure | Consumers before | Rebalance from failure (ms) | Coordinator rebalance (ms) | Drain rate (records/s) | Duplicates | Gaps |
|---|---|---|---|---|---|---|
| join  | 2 | 545  | 529 | 2659 | 0    | 0 |
| join  | 3 | 551  | 535 | 2623 | 0    | 0 |
| join  | 4 | 547  | 532 | 2534 | 0    | 0 |
| join  | 6 | 544  | 531 | 4892 | 0    | 0 |
| leave | 2 | 549  | 537 | 947  | 0    | 0 |
| leave | 3 | 551  | 538 | 1827 | 0    | 0 |
| leave | 4 | 547  | 533 | 2559 | 0    | 0 |
| leave | 6 | 549  | 539 | 2624 | 0    | 0 |
| crash | 2 | 3550 | 500 | 945  | 6.0  | 0 |
| crash | 3 | 3558 | 500 | 1820 | 18.7 | 0 |
| crash | 4 | 3385 | 498 | 2461 | 16.3 | 0 |
| crash | 6 | 3547 | 500 | 1290 | 1.7  | 0 |

- **Graceful leave:** about 550 ms, under the 1 s target.
- **Crash:** about 3.4–3.6 s from the kill to the new assignment, under the 6 s target (2 × session
  timeout). Most of this is the 3 s session timeout needed to detect the failure.
- **Gaps:** 0 in every run. Duplicates appear only after a crash, as at-least-once delivery allows.

| Rebalance time | Rebalance time from failure | Backlog drain rate |
|---|---|---|
| ![Rebalance time](experiments/rebalance_time.png) | ![Rebalance from failure](experiments/rebalance_from_failure.png) | ![Drain rate](experiments/drain_rate.png) |
