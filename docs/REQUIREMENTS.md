# Project 49 — Distributed Event Log with Dynamic Consumer Rebalancing

> Language: **Go** · Inspiration: **Apache Kafka**
> Concepts: partitioning, replication, consumer coordination, fencing, backpressure, at-least-once delivery

## 1. Problem Statement (from the project brief)

> Implement a Kafka-inspired partitioned, replicated event log with consumer groups and persistent
> offsets. Reassign partitions when consumers join, leave, or fail, and reject offset updates from
> expired owners. Add bounded queues and backpressure; demonstrate consumer recovery without
> skipping committed events. Assign each partition an ownership generation, and commit offsets
> only from the current generation. Bound unprocessed deliveries per consumer and resume from
> the last committed offset. Crash a consumer between processing and commit to show duplicate
> delivery, then measure rebalance time and backlog drain rate.

## 2. Objectives

| # | Objective | How it is shown |
|---|-----------|-----------------|
| O1 | Store events in a **partitioned, replicated, durable** log | Topic split into N partitions, each replicated to R brokers, persisted to disk |
| O2 | Let **consumer groups** share the work of reading a topic | Each partition is owned by exactly one consumer in a group at a time |
| O3 | Keep **persistent committed offsets** per (group, partition) | Offsets survive consumer and broker restarts |
| O4 | **Rebalance dynamically** when consumers join, leave or fail | Partitions are reassigned automatically after membership changes |
| O5 | **Fence stale owners** with ownership generations | Offset commits from an old generation are rejected |
| O6 | Apply **bounded queues and backpressure** | Limits on unprocessed deliveries per consumer and on broker queues |
| O7 | Provide **at-least-once delivery** | A recovered consumer resumes from the last committed offset and never skips a committed event |
| O8 | **Show duplicate delivery** after a crash between processing and commit | Fault-injection experiment |
| O9 | **Measure** rebalance time and backlog drain rate | Benchmark harness that reports the numbers |
| O10 | **Survive controller failure** without breaking fencing | A Raft quorum elects a new controller, which restores group state and `ownerGen` from the replicated metadata log |

## 3. Scope and Assumptions

- Cluster of **3–5 broker processes** on localhost or in containers. Each broker has its own data directory.
- Default topic: **6 partitions, replication factor 3**. Both are configurable.
- The brokers form a **controller quorum** using Raft (3 voters by default). The Raft leader is the **active controller**: it handles metadata, partition leadership, and group coordination. If it fails, the remaining majority elects a new controller, which restores the full cluster and group state from the replicated metadata log (see §4.8).
- Delivery guarantee is **at-least-once**. Exactly-once is out of scope.
- Communication is **gRPC** (protobuf). Clients are Go libraries plus CLI tools.
- Failure model: crash-stop or crash-recover processes, message delay or loss, and network partitions that isolate a broker. Byzantine faults are out of scope.

## 4. Functional Requirements

### 4.1 Event Log (Storage)
- **FR-1** Topics hold one or more partitions. Each partition is an append-only, ordered log, and each record gets a monotonically increasing **offset**.
- **FR-2** Records hold `{offset, key, value, timestamp, crc}`. Producers choose the partition with `hash(key) % N`, or round-robin when there is no key.
- **FR-3** Each partition log is stored on disk as **segment files** with an offset index. A record is checksummed with CRC32, and a torn tail is truncated on restart.
- **FR-4** Reads by offset (`Fetch(partition, offset, maxBytes)`) return records in order.
- **FR-5** Segments are retained by size or time.

### 4.2 Replication
- **FR-6** Each partition has one **leader** and R−1 **followers**. Producers write only to the leader.
- **FR-7** Followers pull from the leader. The leader tracks the **In-Sync Replica (ISR)** set and the **high watermark (HW)**, which is the highest offset replicated to every ISR member.
- **FR-8** Producer acknowledgement modes are `acks=1` (leader only) and `acks=all` (all ISR members). `acks=all` is the default.
- **FR-9** Consumers can read only up to the **HW**, so they never see events that could be lost.
- **FR-10** When a leader fails, the controller elects a new leader from the ISR and bumps the **leader epoch**. A returning old leader truncates its log to the new leader's history.

### 4.3 Consumer Groups and Coordination
- **FR-11** Consumers join a **group** with `JoinGroup(groupID, memberID, topics)` and stay alive with periodic **heartbeats**.
- **FR-12** The **Group Coordinator** detects these membership changes:
  - **join**: a new member arrives
  - **leave**: a graceful `LeaveGroup` call
  - **fail**: no heartbeat within `session.timeout`
- **FR-13** Each membership change triggers a **rebalance**. The coordinator bumps the **group generation**, computes a new assignment (range, round-robin, or sticky), and sends it to all members.
- **FR-14** Each partition gets an **ownership generation** (`ownerGen`) that is bumped whenever its owner changes. The assignment tells each owner its `(partition, ownerGen)`.
- **FR-15** No partition is owned by two consumers of the same group at the same time.

### 4.4 Offsets and Fencing
- **FR-16** Consumers commit offsets with `CommitOffset(group, partition, offset, memberID, ownerGen)`.
- **FR-17** The coordinator **accepts a commit only if** `memberID` is the current owner **and** `ownerGen` equals the current generation. Any other commit is rejected with `ERR_FENCED`.
- **FR-18** Committed offsets are stored **durably and replicated** in the internal topic `__consumer_offsets`, so they survive a coordinator crash.
- **FR-19** A newly assigned owner starts at the **last committed offset**, or at the earliest/latest offset per policy if nothing was committed.
- **FR-20** A fenced consumer must stop processing that partition immediately and rejoin.

### 4.5 Bounded Queues and Backpressure
- **FR-21** Each consumer has a cap of **`max.unacked`** deliveries per partition: records delivered but not yet committed. The broker or client stops fetching once the cap is reached.
- **FR-22** The consumer client uses a **bounded in-memory channel** between the fetcher and the processor. When the channel is full, fetching blocks.
- **FR-23** Each broker partition leader has a **bounded append queue**. When it is full, producers get `ERR_BACKPRESSURE` with a retry-after hint, and the producer client backs off exponentially.
- **FR-24** Followers that fall behind are throttled and removed from the ISR. They are not allowed to stall the leader.

### 4.6 At-least-once Delivery and Recovery
- **FR-25** The consumer processing loop is **process → commit**. An offset is committed only after its event has been processed.
- **FR-26** After a consumer crash, the new owner resumes from the last committed offset. **No committed event is skipped.** Events processed but not committed **may be redelivered**.
- **FR-27** A **fault-injection hook** crashes a consumer *between processing and commit* (for example `CRASH_AFTER_PROCESS=<n>`) so duplicates can be shown.

### 4.7 Observability and Experiments
- **FR-28** Metrics: produce/consume throughput, consumer lag per partition, rebalance count and duration, fenced commits, duplicates, and backpressure events.
- **FR-29** Every component writes structured logs (JSON).
- **FR-30** A benchmark harness measures:
  - **Rebalance time**: from the membership change being detected to every partition being assigned *and* fetching again
  - **Backlog drain rate**: records/sec of lag reduction after recovery
  - **Duplicate count** and a **gap check** (must be zero gaps)
- **FR-31** A **verifier** checks the consumed output against what was produced. It confirms that every committed offset was processed at least once, that no gaps exist, and reports the duplicates.

### 4.8 Controller Fault Tolerance
- **FR-32** The brokers run a **Raft controller quorum** (3 voters by default, an odd number, configurable). The Raft leader is the only **active controller** and also hosts the **Group Coordinator**. A Go Raft library (e.g. `hashicorp/raft`) is used instead of a hand-written Raft.
- **FR-33** Every controller decision is written to a replicated **metadata log** and takes effect only after a majority has committed it:
  - cluster state: broker registrations, partition replica sets, leaders, ISR, leader epochs
  - group state: members, group generation, assignments, and every partition's `ownerGen`

  The metadata log is snapshotted periodically, so a restarted broker can recover it quickly.
- **FR-34** Each controller term has a **controller epoch** (the Raft term). Every request from the controller or coordinator to a broker carries it, and brokers reject requests with an older epoch with `ERR_STALE_CONTROLLER`.
- **FR-35** When the active controller fails or loses its majority, the remaining majority elects a new one. Before serving any request, the new controller:
  1. Applies the full metadata log, so `ownerGen`, assignments and leader epochs continue from their last committed values.
  2. Rebuilds the committed-offset cache by replaying `__consumer_offsets`.
  3. Sends its new controller epoch to every broker, so late writes from the old controller are rejected.
- **FR-36** `ownerGen`, group generation and leader epoch **never go backwards or get reused** across controller failovers. A commit fenced before a failover stays fenced after it.
- **FR-37** A controller that loses its majority (for example on the minority side of a network partition) **stops acting as controller**. It does not accept commits, change ownership, or elect partition leaders. The coordinator confirms it still holds Raft leadership before acknowledging a commit.
- **FR-38** Writes to `__consumer_offsets` carry the controller epoch. The partition leader for `__consumer_offsets` rejects writes with an epoch older than the latest one it has seen.
- **FR-39** Clients find the active controller and coordinator through `Metadata` on any broker. A request sent to a broker that is not the coordinator gets `ERR_NOT_COORDINATOR`, and the client rediscovers the coordinator and retries.
- **FR-40** After a coordinator failover, consumers rejoin the new coordinator. The new coordinator gives every restored member a fresh `session.timeout` grace period before expiring it, so members aren't removed just because the coordinator moved.
- **FR-41** While no controller is active, partition leaders keep serving produce and fetch requests with their current ISR. Only metadata changes (leader election, ISR changes, rebalances, commits) wait for the new controller.

## 5. Non-Functional Requirements

| Category | Requirement |
|----------|-------------|
| Durability | `acks=all` writes survive the loss of R−1 replicas. Committed offsets are never lost. |
| Correctness | No two owners per partition per group. No two active controllers. No stale commits accepted, including across controller failovers. No committed events skipped. |
| Availability | The cluster stays writable while at least `min.insync.replicas` brokers are alive. The controller survives the loss of a minority of the controller quorum (1 of 3). |
| Performance | Target ≥ 10k msgs/s on localhost with 3 brokers. Rebalance under 2 × `session.timeout` on failure, under 1 s on graceful leave. New controller active within 5 s of the old one failing. |
| Boundedness | Memory per consumer and per partition queue is bounded by configuration. |
| Testability | Deterministic fault injection (kill, pause, delay, crash-before-commit, isolating a broker). Each experiment can be run with one script. |
| Portability | Pure Go (≥1.22). Brokers, producers and consumers run as separate local processes (Linux, macOS or WSL2) or as containers with Docker Compose. |

## 6. Required Demonstrations

1. **Join**: start 1 consumer with 6 partitions, add consumers 2 and 3, and show the partitions spread evenly.
2. **Graceful leave**: stop one consumer with `LeaveGroup` and show its partitions reassigned quickly.
3. **Failure**: `kill -9` a consumer, then show the session timeout, the rebalance, and the new owner resuming from the committed offset.
4. **Fencing**: pause a consumer (SIGSTOP) past the session timeout, let a rebalance happen, resume it (SIGCONT), and show its commit **rejected** (`ERR_FENCED`).
5. **Duplicate delivery**: crash a consumer between processing and commit, and show the uncommitted batch redelivered to the new owner with zero skipped events.
6. **Backpressure**: use a slow consumer and a fast producer, and show deliveries capped at `max.unacked` and producer throttling once the broker queue fills.
7. **Broker failure**: kill a partition leader, show the new leader elected from the ISR, and show no acknowledged event lost.
8. **Controller failure**: while producers and consumers run, kill the active controller (which is also a partition leader). Show:
   - a new controller elected with a higher controller epoch
   - consumers rejoining the new coordinator, with `ownerGen` continuing from its old value
   - a zombie consumer's commit from before the failover still rejected (`ERR_FENCED`)
   - zero gaps and no acknowledged event lost

   Also isolate the controller with a simulated network partition, and show it stops acting as controller while the majority elects a new one.
9. **Measurements**: graphs or tables of rebalance time and backlog drain rate across consumer counts and failure types, plus controller failover time.

## 7. System Architecture (Flowchart)

### 7.1 Component Architecture

```mermaid
flowchart TB
    subgraph Producers
        P1[Producer 1]
        P2[Producer 2]
    end

    subgraph Cluster["Broker Cluster (3 brokers)"]
        direction TB
        subgraph B0["Broker 0 — Active Controller (Raft leader) + Group Coordinator"]
            CTRL[Controller<br/>metadata, leader election, ISR]
            GC[Group Coordinator<br/>membership, heartbeats,<br/>generations, assignment]
            ML[(Metadata log<br/>Raft-replicated)]
            OS[(__consumer_offsets<br/>replicated)]
            CTRL -- commit decisions --> ML
            GC -- ownerGen, assignments --> ML
            GC -- validate memberID + ownerGen --> OS
        end
        subgraph B1["Broker 1 — Controller follower"]
            L0[(P0 Leader)]
            F1[(P1 Follower)]
            ML1[(Metadata log copy)]
        end
        subgraph B2["Broker 2 — Controller follower"]
            L1[(P1 Leader)]
            F0[(P0 Follower)]
            ML2[(Metadata log copy)]
        end
        L0 -- replicate / pull --> F0
        L1 -- replicate / pull --> F1
        ML -- Raft replication --> ML1
        ML -- Raft replication --> ML2
        CTRL -. leadership + ISR updates .-> B1
        CTRL -. leadership + ISR updates .-> B2
    end

    subgraph Group["Consumer Group G1"]
        C1[Consumer A<br/>bounded queue<br/>max.unacked]
        C2[Consumer B<br/>bounded queue<br/>max.unacked]
    end

    P1 -- "Produce (acks=all)" --> L0
    P2 -- "Produce (acks=all)" --> L1
    L0 -. "ERR_BACKPRESSURE when queue full" .-> P1

    C1 -- "Join / Heartbeat / Commit(ownerGen)" --> GC
    C2 -- "Join / Heartbeat / Commit(ownerGen)" --> GC
    GC -- "Assignment {partition, ownerGen}" --> C1
    GC -- "Assignment {partition, ownerGen}" --> C2
    C1 -- "Fetch up to High Watermark" --> L0
    C2 -- "Fetch up to High Watermark" --> L1

    METRICS[Metrics + Bench Harness<br/>rebalance time, drain rate,<br/>duplicates, gap check]
    Group -.-> METRICS
    Cluster -.-> METRICS
```

### 7.2 Consumer Lifecycle, Rebalance and Fencing Flow

```mermaid
flowchart TD
    A([Consumer starts]) --> B[JoinGroup to Coordinator]
    B --> C{Membership changed?}
    C -- yes --> D[Coordinator bumps group generation<br/>and computes assignment]
    D --> E[Bump ownerGen for each partition whose owner changed]
    E --> F[Send assignment partition, ownerGen to members]
    C -- no --> F
    F --> G[Fetch committed offset for each owned partition]
    G --> H[Fetch records from leader, up to HW]
    H --> I{Unacked deliveries < max.unacked<br/>and local queue not full?}
    I -- no --> J[Pause fetching — backpressure] --> I
    I -- yes --> K[Enqueue into bounded channel]
    K --> L[Process event]
    L --> M{Crash injected<br/>before commit?}
    M -- yes --> X([Consumer dies<br/>heartbeats stop])
    X --> Y[Session timeout detected by Coordinator]
    Y --> D
    M -- no --> N[CommitOffset partition, offset, memberID, ownerGen]
    N --> O{ownerGen == current<br/>and member is owner?}
    O -- yes --> P[Persist offset to __consumer_offsets]
    P --> H
    O -- no --> Q[Reject: ERR_FENCED]
    Q --> R[Stop processing partition<br/>and rejoin group]
    R --> B
```

### 7.3 Produce and Replication Flow

```mermaid
flowchart LR
    A[Producer: Produce key, value] --> B[Partitioner: hash key mod N]
    B --> C[Partition Leader]
    C --> D{Append queue full?}
    D -- yes --> E[Return ERR_BACKPRESSURE] --> F[Producer backs off and retries] --> C
    D -- no --> G[Append to segment + index, CRC]
    G --> H[Followers fetch from leader]
    H --> I[Leader updates ISR and High Watermark]
    I --> J{acks=all and all ISR caught up?}
    J -- yes --> K[Ack producer]
    J -- no / timeout --> L[Shrink ISR or return error]
```

### 7.4 Controller Failover Flow

```mermaid
flowchart TD
    A([Active controller crashes<br/>or is partitioned away]) --> B[Raft followers miss leader heartbeats]
    A --> Z[Old controller loses majority:<br/>stops accepting commits and metadata changes]
    B --> C[Election: majority votes for a new leader<br/>new Raft term = new, higher controller epoch]
    C --> D[Apply metadata log:<br/>leaders, ISR, leader epochs,<br/>groups, assignments, ownerGen]
    D --> E[Replay __consumer_offsets<br/>into the offset cache]
    E --> F[Send new controller epoch to all brokers]
    F --> G[Brokers reject requests and offset writes<br/>carrying an older epoch]
    F --> H[Start serving: Metadata points clients<br/>to the new coordinator]
    H --> I[Consumers get ERR_NOT_COORDINATOR,<br/>rediscover and rejoin]
    I --> J[Fresh session.timeout grace for restored members]
    J --> K[Rebalance if needed: ownerGen continues<br/>from last committed value]
    K --> L([Normal operation: fencing still holds])
```

## 8. Key Terminology

| Term | Meaning |
|------|---------|
| Partition | An ordered, append-only shard of a topic |
| Offset | The position of a record within a partition |
| Leader / Follower | The replica that serves writes / the replicas that copy from the leader |
| ISR | In-Sync Replicas: followers caught up within `replica.lag.max` |
| High Watermark (HW) | The highest offset replicated to all ISR members; consumers can read only up to it |
| Group generation | A counter bumped on every rebalance of a consumer group |
| Ownership generation (`ownerGen`) | A per-partition counter bumped whenever its owner changes, used for fencing |
| Fencing | Rejecting requests from a member whose generation is out of date |
| Controller quorum | The brokers that run Raft together to elect the active controller |
| Metadata log | The Raft-replicated log of every controller decision (cluster and group state) |
| Controller epoch | The Raft term of the active controller; requests carrying an older epoch are rejected |
| `max.unacked` | The maximum number of deliveries a consumer may hold without committing |
| Backlog drain rate | How quickly consumer lag shrinks after recovery (records/sec) |
