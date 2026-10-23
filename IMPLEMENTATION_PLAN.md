# Implementation Plan — Project 49: Distributed Event Log with Dynamic Consumer Rebalancing (Go)

The full requirements are in [REQUIREMENTS.md](REQUIREMENTS.md). This plan breaks the work into phases. Each phase ends with something that can be run and tested.

## 1. Tech Stack

| Concern | Choice |
|---------|--------|
| Language | Go 1.22+ |
| RPC | gRPC + Protocol Buffers (`google.golang.org/grpc`, `protoc-gen-go`) |
| Storage | Custom segment files (`os`, `bufio`, `hash/crc32`), fsync policy configurable |
| Controller consensus | `hashicorp/raft` with `raft-boltdb` for the Raft log and stable store |
| Config | YAML (`gopkg.in/yaml.v3`) + flags |
| Logging | `log/slog` (JSON handler) |
| Metrics | Custom counters/gauges/timers served as JSON at `/metrics`, JSONL event logs and CSV export for experiments |
| Testing | `testing`, race detector (`go test -race`) |
| Multi-node runs | Local multi-process mode via `scripts/cluster.sh` (3 broker processes on localhost) |
| Plots | Python/matplotlib or gnuplot over the CSV output (experiments only) |

## 2. Repository Layout

```
Distributed_Kafka/
├── cmd/
│   ├── broker/          # broker binary (controller role is elected by the Raft quorum)
│   ├── producer/        # CLI load generator
│   ├── consumer/        # CLI consumer with fault-injection flags
│   ├── verifier/        # checks produced vs consumed (gaps, duplicates)
│   └── bench/           # experiment runner: rebalance time, drain rate
├── proto/               # .proto definitions + generated code
├── internal/
│   ├── storage/         # segment, index, partition log, recovery
│   ├── broker/          # gRPC server, partition manager, append queue
│   ├── replication/     # follower fetcher, ISR, high watermark, truncation
│   ├── controller/      # metadata, leader election, broker liveness
│   ├── metadata/        # Raft FSM: metadata log, snapshots, controller epoch
│   ├── coordinator/     # consumer groups, heartbeats, generations, assignment, offsets
│   ├── assignor/        # range / round-robin / sticky strategies
│   ├── client/          # producer & consumer libraries (backpressure, bounded queues)
│   ├── metrics/         # prometheus + CSV recorders
│   └── faults/          # fault injection hooks (crash points, delays)
├── configs/             # broker-0.yaml, broker-1.yaml, ...
├── scripts/             # cluster.sh, demo-*.sh, experiments
├── experiments/         # results (CSV) + plots
├── REQUIREMENTS.md
└── IMPLEMENTATION_PLAN.md
```

## 3. Core Data Structures (sketch)

```go
// storage
type Record struct {
    Offset    int64
    Key       []byte
    Value     []byte
    Timestamp int64
    CRC       uint32
}

type PartitionLog interface {
    Append(recs []Record) (baseOffset int64, err error)
    Read(offset int64, maxBytes int) ([]Record, error)
    LogEndOffset() int64
    TruncateTo(offset int64) error
}

// replication
type PartitionState struct {
    Topic        string
    ID           int32
    Leader       int32
    LeaderEpoch  int32
    Replicas     []int32
    ISR          []int32
    HighWatermark int64
}

// coordinator
type Group struct {
    ID          string
    Generation  int32                    // bumped on every rebalance
    State       GroupState               // Empty | PreparingRebalance | Stable
    Members     map[string]*Member       // memberID -> member
    Ownership   map[TopicPartition]Owner // current owner per partition
}

type Owner struct {
    MemberID string
    OwnerGen int64 // bumped whenever this partition's owner changes
}

type Member struct {
    ID            string
    LastHeartbeat time.Time
    Assigned      []TopicPartition
}
```

## 4. gRPC API (proto outline)

```proto
service Broker {
  rpc Produce(ProduceRequest)       returns (ProduceResponse);       // acks, ERR_BACKPRESSURE
  rpc Fetch(FetchRequest)           returns (FetchResponse);         // reads up to HW
  rpc ReplicaFetch(ReplicaFetchRequest) returns (ReplicaFetchResponse); // follower pull
  rpc Metadata(MetadataRequest)     returns (MetadataResponse);
}

service Controller {
  rpc BrokerHeartbeat(BrokerHeartbeatRequest) returns (BrokerHeartbeatResponse);
  rpc UpdateISR(UpdateISRRequest)   returns (UpdateISRResponse);
  rpc CreateTopic(CreateTopicRequest) returns (CreateTopicResponse);
}

service GroupCoordinator {
  rpc JoinGroup(JoinGroupRequest)   returns (JoinGroupResponse);     // returns generation + assignment
  rpc Heartbeat(HeartbeatRequest)   returns (HeartbeatResponse);     // REBALANCE_IN_PROGRESS signal
  rpc LeaveGroup(LeaveGroupRequest) returns (LeaveGroupResponse);
  rpc CommitOffset(CommitOffsetRequest) returns (CommitOffsetResponse); // ERR_FENCED
  rpc FetchOffset(FetchOffsetRequest)   returns (FetchOffsetResponse);
}
```

Error codes: `OK`, `NOT_LEADER`, `ERR_BACKPRESSURE`, `ERR_FENCED`, `UNKNOWN_MEMBER`, `REBALANCE_IN_PROGRESS`, `OFFSET_OUT_OF_RANGE`, `NOT_ENOUGH_REPLICAS`, `ERR_STALE_CONTROLLER`, `ERR_NOT_COORDINATOR`.

Every controller→broker and coordinator→broker request carries a `controller_epoch` field.

## 5. Phased Plan

### Phase 0 — Project Setup
- `go mod init`, Makefile (`build`, `proto`, `test`, `lint`), CI-free local checks with `golangci-lint`.
- Write the `.proto` files and generate code.
- Config loader and `slog` logger.

**Done when:** `make build` produces all binaries and `make test` runs.

### Phase 1 — Storage Engine (single node, no network)
- Segment file format: `[len][crc][offset][ts][keyLen][key][valLen][value]`.
- Sparse offset index (`.index`) for binary search into segments.
- Segment rollover by size, retention by size or time.
- Recovery on startup: scan the last segment, validate CRCs, and truncate a torn tail.
- Configurable fsync: `every-write` | `interval` | `os`.

**Tests:** append/read round-trip, rollover, crash recovery with a truncated file, and reading from arbitrary offsets.

### Phase 2 — Single Broker with Produce/Fetch
- gRPC server, topic creation, partition manager.
- Producer client with a partitioner (`hash(key) % N`, round-robin when there is no key) and batching.
- **Bounded append queue** per partition, implemented as a buffered channel feeding a single writer goroutine. When it is full, return `ERR_BACKPRESSURE` with retry-after.
- Producer client exponential backoff with jitter.
- Simple consumer `Fetch(offset)` loop.

**Done when:** the CLI producer and consumer can move 100k records through one broker, and an overloaded broker throttles producers instead of OOMing.

### Phase 3 — Replication and Controller
- Static cluster config (broker IDs and addresses). The brokers form a 3-voter `hashicorp/raft` quorum, and the Raft leader is the active controller.
- Metadata FSM: every controller decision (broker registration, replica sets, leader, ISR, leader epoch) is a command applied through `raft.Apply`. Snapshots via `FSMSnapshot`.
- **Controller epoch** = Raft term. Brokers keep the highest epoch seen and reject older requests with `ERR_STALE_CONTROLLER`.
- On becoming leader (`raft.LeaderCh`): wait for `raft.Barrier()` so all committed entries are applied, then push the new epoch to all brokers before serving.
- On losing leadership: stop the controller and coordinator loops immediately.
- Controller assigns partition replicas round-robin across brokers and picks leaders.
- Follower fetcher goroutine per partition that pulls `ReplicaFetch` from the leader.
- Leader tracks follower LEO, maintains the **ISR** (removes followers lagging past `replica.lag.time.max`), and advances the **high watermark**.
- `acks=all`: the produce request waits until HW ≥ the batch's last offset, or times out. Enforce `min.insync.replicas`.
- Consumers' `Fetch` is capped at the HW.
- Leader failover: the controller detects a missed broker heartbeat, elects a new leader from the ISR, and bumps the **leader epoch**. The old leader truncates to the new leader's log on rejoin.

**Tests:** kill the leader during produce and verify that no `acks=all` record is lost; check that a follower catches up after restart. Kill the active controller and check that a new one is elected, leader epochs continue, and the old controller's requests are rejected after it restarts. Isolate the controller and check that it steps down.

### Phase 4 — Group Coordinator and Rebalancing
- Coordinator runs on the active controller. Group state machine: `Empty → PreparingRebalance → Stable`.
- Group state changes (members, generation, assignment, `OwnerGen`) are committed through the Raft metadata log before they are sent to members.
- After a coordinator failover, restored members get a fresh `session.timeout` grace period. Clients that hit `ERR_NOT_COORDINATOR` call `Metadata`, find the new coordinator and rejoin.
- `JoinGroup`: register the member and trigger a rebalance. Wait for a short join window (`rebalance.delay`) to batch joins.
- Membership changes detected:
  - **join**: a new `JoinGroup`
  - **leave**: `LeaveGroup`
  - **fail**: a heartbeat-checker goroutine finds `now - LastHeartbeat > session.timeout`
- On rebalance:
  1. `Generation++`.
  2. Run the assignor. Start with **range** and **round-robin**, then add a **sticky** strategy that keeps existing owners where possible to cut movement.
  3. For every partition whose owner changed, `OwnerGen++` and record the new owner.
  4. Answer heartbeats with `REBALANCE_IN_PROGRESS`. Members rejoin and get `{partition, ownerGen}` lists.
- Eager protocol: members stop and commit their partitions before rejoining. Cooperative/incremental rebalancing is a stretch goal.

**Tests:** unit-test the assignors for balance and stickiness. Integration tests for join, leave and fail checking that each partition has exactly one owner at all times.

### Phase 5 — Persistent Offsets and Fencing
- Internal topic `__consumer_offsets` (replicated like any other topic, RF=3). Commit records are `{group, topic, partition, offset, memberID, ownerGen}`.
- The coordinator keeps an in-memory cache `map[(group,tp)]offset`. On coordinator failover, the cache is rebuilt by replaying `__consumer_offsets`.
- `CommitOffset` validation, done atomically under the group lock:
  ```go
  owner := g.Ownership[tp]
  if req.MemberID != owner.MemberID || req.OwnerGen != owner.OwnerGen {
      return ERR_FENCED
  }
  if err := raft.VerifyLeader().Error(); err != nil {
      return ERR_NOT_COORDINATOR  // lost leadership, so we cannot vouch for ownership
  }
  appendToOffsetsTopic(..., controllerEpoch)   // acks=all; offsets leader rejects older epochs
  ```
- `FetchOffset` returns the last committed offset. The new owner starts from it, or uses `auto.offset.reset` when nothing was committed.
- Group ownership and generations live in the Raft metadata log, not in `__consumer_offsets`, so fencing still holds after a coordinator crash.

**Tests:** a stale-generation commit is rejected; offsets survive a coordinator restart; a paused (SIGSTOP) consumer is fenced after it resumes; a consumer fenced before a controller failover is still fenced after it; a commit sent through the old, deposed controller is rejected.

### Phase 6 — Consumer Client: Bounded Delivery and At-least-once
- Consumer pipeline:
  ```
  fetcher goroutine ──► bounded chan (cap = queue.size) ──► processor goroutine ──► committer
  ```
- **`max.unacked`**: the fetcher keeps a semaphore or counter of delivered-but-uncommitted records per partition and stops fetching at the cap. The broker also enforces it server-side by tracking delivered offsets per (member, partition) and returning an empty fetch when the cap is reached. Both sides enforcing it shows real backpressure.
- Processing contract: `process(record)`, then commit (sync, or async batched every N records or T ms).
- On `ERR_FENCED` or `REBALANCE_IN_PROGRESS`: drain or drop the local queue for revoked partitions, stop, and rejoin.
- **Fault injection** (`internal/faults`):
  - `--crash-after-process=N`: `os.Exit(1)` after processing the N-th record and *before* committing
  - `--pause-at=N --pause-for=D`: simulates a GC pause or network stall, which leads to fencing
  - `--slow-process=D`: per-record delay, used for the backpressure demo
- Every processed record is written to a sink file `{consumer, partition, offset, ts}` for the verifier.

**Tests:** crash between process and commit; verify the redelivered records are duplicates and that there are no gaps.

### Phase 7 — Verifier, Metrics and Benchmark Harness
- **Verifier**: reads the producer log (all acked offsets) and the consumer sink files, then reports:
  - gaps (must be 0 for offsets ≤ final committed offset)
  - duplicate count and which crash they came from
- **Metrics**: per-partition lag, rebalance count and duration, fenced commits, backpressure rejections, throughput. Exposed on `/metrics` and dumped to CSV.
- **Bench harness** (`cmd/bench`) drives scenarios and timestamps the events:
  - **Rebalance time** = `t(all partitions assigned and first fetch after rebalance)` − `t(membership change detected)`. Also reported from the moment of the actual kill, which includes the session timeout.
  - **Backlog drain rate** = `Δlag / Δt` from recovery until lag ≈ 0.
- Parameter sweeps: consumers {1, 2, 4, 6}, failure types {join, leave, crash}, `session.timeout` {1s, 3s, 6s}, `max.unacked` {10, 100, 1000}.

### Phase 8 — Demos, Experiments and Report
- Scripts in `scripts/` covering each demonstration in REQUIREMENTS §6:
  `demo-join.sh`, `demo-leave.sh`, `demo-crash.sh`, `demo-fencing.sh`, `demo-duplicates.sh`, `demo-backpressure.sh`, `demo-broker-failover.sh`, `demo-controller-failover.sh`.
- Brokers, producers and consumers run as local processes. Network faults use the in-process hooks (`kafkactl isolate`, `heal`, `delay`).
- Plots: rebalance time vs. consumers and failure type; drain rate vs. `max.unacked` and consumer count.
- Final README covering architecture, how to run, results, and known limitations.

## 6. Testing Strategy

| Level | What |
|-------|------|
| Unit | storage (segments, recovery), assignors, coordinator state machine, fencing checks, HW computation |
| Integration (in-process) | multi-broker cluster in one test with real gRPC on ephemeral ports |
| Fault tests | kill/pause brokers and consumers through test hooks; assert invariants |
| Invariants checked | ≤1 owner per partition per group; no accepted stale commit; no gaps up to committed offset; no loss of `acks=all` records |
| Race detection | all tests run with `-race` |
| End-to-end | demo scripts with verifier output as pass/fail |

## 7. Milestones and Timeline (suggested, 6 weeks)

| Week | Deliverable |
|------|-------------|
| 1 | Phase 0–1: setup, storage engine with recovery |
| 2 | Phase 2: single broker produce/fetch, producer backpressure |
| 3 | Phase 3: replication, ISR, HW, leader failover |
| 4 | Phase 4–5: group coordinator, rebalancing, persistent offsets, fencing |
| 5 | Phase 6–7: consumer pipeline, max.unacked, fault injection, verifier, metrics |
| 6 | Phase 8: experiments, plots, demo scripts, report |

## 8. Key Configuration Parameters

| Parameter | Default | Purpose |
|-----------|---------|---------|
| `num.partitions` | 6 | partitions per topic |
| `replication.factor` | 3 | replicas per partition |
| `min.insync.replicas` | 2 | required ISR for `acks=all` |
| `replica.lag.time.max` | 2s | ISR eviction threshold |
| `append.queue.size` | 1000 | broker bounded queue per partition |
| `session.timeout` | 3s | consumer failure detection |
| `heartbeat.interval` | 500ms | consumer heartbeat period |
| `rebalance.delay` | 300ms | join batching window |
| `max.unacked` | 100 | max uncommitted deliveries per consumer-partition |
| `consumer.queue.size` | 500 | bounded fetcher→processor channel |
| `commit.interval` | 200ms / 50 records | async commit batching |
| `auto.offset.reset` | earliest | start position with no committed offset |

## 9. Risks and Mitigations

| Risk | Mitigation |
|------|------------|
| Controller is a single point of failure | 3-voter Raft controller quorum (`hashicorp/raft`). All cluster and group state lives in the Raft metadata log, and the controller epoch fences a deposed controller. |
| Raft integration eats the schedule | Use the library rather than writing Raft by hand; keep the FSM small (plain commands, JSON snapshots). |
| Split ownership during rebalance | Eager revoke before reassign, plus ownerGen fencing on commits (and optionally on fetch). |
| Timing-dependent flaky tests | Injectable clock (`clock.Clock` interface) for heartbeats and timeouts in unit tests. |
| Replication complexity eats the schedule | Ship Phases 4–6 (the core of the project) on top of a working Phase 3 that has a simplified ISR first. |
| Disk fsync slows benchmarks | Make fsync policy configurable and report which one was used. |

## 10. Stretch Goals
- Cooperative (incremental) rebalancing, compared against eager rebalance time.
- Fencing on `Fetch`, not only on `CommitOffset`.
- Idempotent producer (producer ID + sequence numbers) to dedupe retries.
- Log compaction for `__consumer_offsets`.
