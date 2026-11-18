# Architecture

How the distributed event log is built. Setup and usage are in the
[README](../README.md); requirements in [REQUIREMENTS.md](../REQUIREMENTS.md);
the phased design in [IMPLEMENTATION_PLAN.md](../IMPLEMENTATION_PLAN.md); the
final report with results in [report/report.pdf](report/report.pdf).

![architecture](architecture.png)

## 1. Processes and roles

Every **broker** process runs the same code and plays several roles:

| Role | Package | Active on |
|---|---|---|
| Partition replicas (leader or follower) | `internal/replication`, `internal/storage` | every broker hosting the partition |
| Raft voter holding the metadata state machine | `internal/metadata` (`hashicorp/raft`) | every broker (3-voter quorum) |
| **Controller**: broker liveness, leader election, ISR changes, topic creation | `internal/controller` | the Raft leader only |
| **Group coordinator**: membership, rebalancing, ownerGen fencing, offsets | `internal/coordinator` | the Raft leader only |
| gRPC server, replica manager, offsets store, metrics | `internal/broker` | every broker |

Clients (`internal/client`) are the producer, the group consumer and an admin
client. The command-line tools in `cmd/` wrap them: `producer`, `consumer`,
`kafkactl`, `verifier`, `bench`. The wire protocol is `proto/kafka.proto`
(gRPC + Protocol Buffers).

Because the controller and the coordinator are not separate processes but
roles of whichever broker leads the Raft quorum, **there is no single point of
failure**: if that broker dies or is isolated, another broker wins the Raft
election, replays the committed metadata and takes over both roles.

## 2. Metadata and the controller quorum

All cluster and group decisions are commands applied through Raft
(`internal/metadata/fsm.go`): broker registrations, topics and replica sets,
partition leaders, **leader epochs**, ISRs, consumer groups, members,
generations and per-partition **ownerGen**. The FSM is snapshotted.

* **Controller epoch** = the Raft term. A newly elected controller first waits
  for `Barrier()` so it has applied everything, then serves. Requests carrying
  an older controller epoch are rejected with `ERR_STALE_CONTROLLER`; writes to
  `__consumer_offsets` carry the controller epoch, so a deposed controller
  cannot commit offsets.
* **Broker liveness**: brokers heartbeat the active controller every 500 ms; a
  broker silent for the broker session timeout (3 s) is declared dead, removed
  from ISRs, and every partition it led gets a new leader **from the ISR** with
  `leader_epoch + 1`.
* **Isolation**: `kafkactl isolate` cuts a broker off (gRPC and Raft) in
  software. An isolated controller loses its Raft lease and steps down; the
  other two elect a new one.

## 3. Storage

`internal/storage` keeps each partition replica as segment files
(`<base>.log`) with a sparse offset index (`<base>.index`). Each record frame
is `[len][crc32][offset | timestamp | leaderEpoch | producerID | sequence |
key | value]`. Startup recovery truncates a torn or corrupt tail, rebuilds a
missing index, and keeps a leader-epoch cache (epoch → first offset) used for
divergence detection. Retention by size and time, configurable fsync policy
(`every-write | interval | os`), and a high-watermark checkpoint.

## 4. Replication

`internal/replication/partition.go`:

* The **leader** appends through a single writer goroutine fed by a **bounded
  append queue** (`append_queue_size`). A full queue returns
  `ERR_BACKPRESSURE` with a retry-after hint instead of buffering.
* **Followers** pull with `ReplicaFetch(fetch_offset, last_fetched_epoch)`.
  The leader checks the follower's last epoch against its own epoch cache; on
  divergence it answers with the diverging epoch and end offset, and the
  follower truncates before continuing (Kafka's KIP-320 approach).
* **High watermark** = min LEO over the ISR. Consumers only read below it, so
  they only see records stored on every in-sync replica. `acks=all` waits until
  the HW passes the batch; with fewer than `min.insync.replicas` (2) ISR members
  the produce is refused.
* **ISR**: followers that have not caught up for `replica_lag_time_max` (2 s)
  are removed, and caught-up followers re-added, through `AlterISR` committed by
  the controller.
* **Idempotent producer** (added in the `improvements` branch, one of the
  plan's stretch goals): every producer gets a random 62-bit producer id; record
  *i* of a batch carries sequence `base_sequence + i`, fixed before the first
  attempt. The leader keeps the last sequence and offset per producer and
  acknowledges a retried batch whose sequences were already appended without
  writing it again (`ProduceResponse.duplicate`, at the original offsets).
  Because the id and sequence are stored in every record, followers and a newly
  elected leader rebuild the same state from their log, so retries across a
  leader failover are de-duplicated too.

## 5. Consumer groups, rebalancing and fencing

`internal/coordinator` (on the active controller):

* Group state machine `Empty → PreparingRebalance → Stable`. Join, graceful
  leave and session expiry (missed heartbeats for `session.timeout`, 3 s) all
  trigger a rebalance; joins arriving within `rebalance.delay` (300 ms) are
  batched.
* **Eager protocol**: members stop fetching and commit before rejoining; the
  coordinator bumps the generation, runs the assignor (`range`, `roundrobin`
  or `sticky`, default sticky) and **increments ownerGen for every partition
  whose owner changed**. The new assignment is committed to Raft before it is
  handed out, so it survives a coordinator failover.
* **Fencing**: a commit `(member, partition, ownerGen, offset)` is accepted only
  from the partition's current owner with the current ownerGen; otherwise
  `ERR_FENCED`. A consumer paused past its session timeout therefore cannot
  overwrite the new owner's progress, even after a controller failover.
* **Offsets** are stored in the replicated internal topic `__consumer_offsets`
  (RF 3, `acks=all`); the coordinator's cache is rebuilt from it after a
  failover. The new owner of a partition resumes from the last committed
  offset (`auto.offset.reset` if none).

## 6. Consumer client and delivery semantics

`internal/client/consumer.go`: per-partition fetcher → bounded queue →
processor → committer. A per-partition semaphore caps delivered-but-uncommitted
records at **`max.unacked`**, so a slow consumer stops fetching instead of
buffering. Records are committed only after they are processed, giving
**at-least-once** delivery: a crash between processing and commit re-delivers
those records (duplicates), never skips any (no gaps). The verifier
(`internal/verify`, `cmd/verifier`) checks exactly that against the producer's
acknowledgement log and the group's committed offsets.

## 7. Fault injection and observability

* Process faults: `scripts/cluster.sh kill|pause|resume|restart`, consumer
  `--crash-after-process N`, SIGSTOP/SIGCONT and SIGKILL in the demos and bench.
* Software faults: `kafkactl isolate|heal|delay` (gRPC and Raft), broker
  `--append-delay` (slow disk) and `--append-queue-size`.
* JSON logs (`log/slog`), `/metrics` (JSON) on every broker, and JSONL event
  logs from consumers for the measurements.

## 8. Key parameters

| Parameter | Default | Where |
|---|---|---|
| partitions / replication factor | 6 / 3 | `topics` |
| `min.insync.replicas` | 2 | `replication` |
| `replica_lag_time_max` | 2 s | `replication` |
| `append_queue_size` | 1000 batches | `replication` |
| broker heartbeat / session timeout | 500 ms / 3 s | `controller` |
| Raft heartbeat / election timeout | 1 s / 1 s | `controller` |
| consumer heartbeat / session timeout | 500 ms / 3 s | consumer flags, `group` |
| `rebalance.delay` | 300 ms | `group` |
| `max.unacked` | 100 per partition | consumer flags |
