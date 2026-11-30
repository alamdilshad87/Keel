# Keel

[![CI](https://github.com/alamdilshad87/Keel/actions/workflows/ci.yml/badge.svg)](https://github.com/alamdilshad87/Keel/actions/workflows/ci.yml)
[![Pages](https://github.com/alamdilshad87/Keel/actions/workflows/pages.yml/badge.svg)](https://alamdilshad87.github.io/Keel/)
![.NET 10](https://img.shields.io/badge/.NET-10-512BD4)
![Tests](https://img.shields.io/badge/tests-287%20passing-brightgreen)

*Raft keeps the cluster upright and on course.*

A distributed, strongly consistent key-value store written from scratch in C# / .NET 10:
its own **LSM storage engine**, its own **Raft** implementation, a **gRPC** cluster with a CLI,
and a test suite built around **deterministic simulation** and a **linearizability checker**.

### ▶ [Live demo](https://alamdilshad87.github.io/Keel/)

A 5-node cluster running the real Raft code in your browser (Blazor WebAssembly).
Kill nodes, cut links and watch elections, replication and snapshots happen.

[![Keel visualizer: five Raft nodes, n1 is leader, messages in flight](docs/visualizer.png)](https://alamdilshad87.github.io/Keel/)

### At a glance

| | |
|---|---|
| **Code** | ~5,900 lines of C# for the system plus ~2,500 of tests; no consensus or storage libraries |
| **Tests** | 287: unit, crash-recovery (real process kills), multi-process cluster, deterministic simulation |
| **Simulation** | 3,000+ seeded runs of a 5-node cluster under crashes, partitions, loss, duplication and reordering, every history checked for linearizability |
| **Throughput** | ~5,300 ops/s, p99 ~17 ms (3 nodes, fsync on every commit, laptop) |
| **Real bug found** | follower commit index moving backwards on a reordered AppendEntries, caught by the simulator, fixed with a regression test |

```
keel put city Lisbon    →  OK (committed at index 42 via http://localhost:7003)
keel get city           →  Lisbon        # linearizable read through the leader (ReadIndex)
docker compose stop node3                # kill the leader; the next request just works
```

---

## What's in it

| | |
|---|---|
| **Storage engine** | Write-ahead log with CRCs, skip-list memtable, SSTables with bloom filters and checksummed blocks, background L0→L1 compaction, atomic MANIFEST. Verified by killing a real writer process mid-write. |
| **Raft** | Leader election, log replication, the §5.4.2 commit rule, persistence of term/vote/log, **pre-vote**, **check-quorum**, **ReadIndex** linearizable reads, fast log backtracking, **snapshots + chunked InstallSnapshot**. Written as a pure state machine: no I/O, no clock, no threads. |
| **Cluster** | gRPC between nodes, client API over gRPC *and* HTTP (followers answer `307` to the leader), exactly-once retries via client sessions, CLI, Docker Compose with 5 nodes. |
| **Proof** | Deterministic simulation of a 5-node cluster with crashes, partitions, message loss, duplication and reordering; every run is replayable from its seed and its client history is checked for linearizability (Wing & Gong / Lowe, as in Porcupine and Knossos). It found a real bug (below). |
| **Showcase** | The simulator compiled to WebAssembly and deployed to GitHub Pages. BenchmarkDotNet micro-benchmarks and an end-to-end load test. GitHub Actions CI on Linux and Windows, plus a nightly simulation soak. |

## Architecture

```mermaid
flowchart LR
    subgraph clients[Clients]
        CLI[keel CLI]
        HTTP[curl / HTTP]
    end

    subgraph node[Kv.Node: one process per node]
        API["Client API<br/>gRPC :700N · HTTP :800N"]
        LOOP["RaftHost<br/>single event loop<br/>(ticks, messages, requests)"]
        SERVER["RaftServer<br/>persist → send → apply → answer"]
        RAFT["RaftNode<br/>pure Raft state machine"]
        LOG[("Raft log + hard state<br/>LSM store, fsync")]
        SM[("KV state machine<br/>LSM store")]
        SNAP[("snapshot.bin")]
        TX["gRPC transport<br/>batched, one-way"]
    end

    PEERS[Other nodes]

    CLI -- gRPC --> API
    HTTP -- "HTTP (307 → leader)" --> API
    API --> LOOP --> SERVER --> RAFT
    SERVER --> LOG
    SERVER --> SM
    SERVER --> SNAP
    SERVER --> TX <--> PEERS
```

The interesting design choice is the split between **`RaftNode`** (pure logic) and everything with side
effects. The node takes ticks and messages as input and returns a `Ready` batch: what to persist,
what to send, what to apply, which reads can be answered. **`RaftServer`** handles a `Ready` in the
only safe order (persist before sending, so a vote or an ack never leaves before it is durable) and
completes client requests. The production node and the simulator run this same `RaftServer`, so
the simulation tests the code that ships, not a model of it.

### A write, end to end

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F1 as Follower 1
    participant F2 as Follower 2
    C->>L: Put(k, v, clientId, seq)
    Note over L: append to log, fsync (group commit)
    par replicate
        L->>F1: AppendEntries
        L->>F2: AppendEntries
    end
    Note over F1,F2: fsync, then ack
    F1-->>L: ack (match = i)
    Note over L: stored on a majority (2 of 3) → committed
    L->>L: apply to the KV state machine
    L-->>C: OK, committed at index i
    Note over C,L: If the reply is lost, the client retries with the same seq: applied once.
```

**Reads** are linearizable by default: the leader records its commit index, confirms with one
heartbeat round that it is still the leader (so a deposed leader can't serve stale data), waits until
that index is applied, then answers (Raft thesis §6.4, *ReadIndex*). `keel get --stale` / `?stale=true`
skips this and reads the contacted node's local copy.

### Storage engine (Phase 1)

```mermaid
flowchart TB
    W[Write] --> WAL["WAL: [len][crc32][batch]<br/>fsync"] --> MEM[Memtable: skip list]
    MEM -- "full → frozen, new WAL" --> IMM[Immutable memtable]
    IMM -- "background flush" --> L0["L0 SSTables (may overlap)"]
    L0 -- "≥ 4 tables → compaction<br/>(drops shadowed versions + tombstones)" --> L1["L1 SSTables (sorted, non-overlapping)"]
    R[Read] -.-> MEM -.-> IMM -.-> L0 -.-> L1
    MAN[("MANIFEST<br/>live tables + WAL position<br/>write-temp → fsync → rename")]
```

* SSTable = 4 KB data blocks + bloom filter (≈1% false positives at 10 bits/key) + index + footer, each section with its own CRC32. Reads use `RandomAccess` positional I/O with pooled `Span<byte>` buffers; WAL replay streams through `System.IO.Pipelines`.
* Readers pin a reference-counted *version* (set of tables), so compaction can retire files while a scan is still reading them.
* Anything in the directory the MANIFEST doesn't mention (a half-written table, an obsolete WAL) is leftover from a crash and is deleted on open.

## Projects

| Path | |
|---|---|
| `src/Kv.Storage` | LSM engine |
| `src/Kv.Raft` | Pure Raft (`RaftNode`), the I/O-free node core (`RaftServer`), the KV state machine and client sessions |
| `src/Kv.Node` | The server: event loop, gRPC transport, durable Raft storage, HTTP + gRPC client API |
| `src/Kv.Client` | Client library: finds the leader, retries safely |
| `src/Kv.Cli` | `keel put / get / delete / status` |
| `src/Kv.Simulator` | Deterministic cluster simulator + linearizability checker (pure, runs in the browser too) |
| `src/Kv.Visualizer` | Blazor WebAssembly front end for the simulator |
| `tests/*` | Storage crash tests, Raft unit + chaos tests, real-cluster integration tests, simulation tests |
| `bench/*` | BenchmarkDotNet micro-benchmarks, end-to-end load test |

## Running it

Requires the .NET 10 SDK (and Docker for the compose cluster).

```bash
dotnet test                                   # ~290 tests, ~1 minute

# A 5-node cluster in Docker
docker compose up --build -d
curl -X PUT --data hello -L http://localhost:8001/kv/greeting   # -L follows the 307 to the leader
curl -L http://localhost:8004/kv/greeting
curl http://localhost:8002/status
export KEEL_ENDPOINTS=http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004,http://localhost:7005
dotnet run --project src/Kv.Cli -- status
docker compose stop node1                     # kill a node (try the leader); keep using the cluster
docker compose down -v

# Or three nodes as local processes (ports/peers come from src/Kv.Node/appsettings.json)
dotnet run --project src/Kv.Node -- --Node:Id=1 --Node:DataDir=data/n1
dotnet run --project src/Kv.Node -- --Node:Id=2 --Node:DataDir=data/n2
dotnet run --project src/Kv.Node -- --Node:Id=3 --Node:DataDir=data/n3
dotnet run --project src/Kv.Cli -- put city Lisbon

# The visualizer, locally
dotnet run --project src/Kv.Visualizer
```

## How it's tested

Distributed systems fail in the interleavings nobody thought of, so most of the effort went into
tests that search for them.

| Layer | What the tests do |
|---|---|
| **Storage crash safety** | A child process writes a seeded workload and prints each batch index once it is durable; the test **kills the process at a random moment** (often mid-flush or mid-compaction), three times in a row per seed, and checks the recovered store equals exactly the acknowledged prefix. Also: truncating the WAL at **every byte offset**, random bit flips, and simulated crashes at each step of flush/compaction/MANIFEST update. |
| **Raft unit tests** | Election rules, vote durability, the Figure 8 commit rule, log repair, pre-vote vs. no pre-vote, check-quorum, ReadIndex, snapshot install (matching, conflicting, stale, out-of-order chunks). Mutation-checked: deleting the commit-term rule, the vote log check, or the snapshot hand-off each makes the suite fail. |
| **Raft chaos** | 5-node in-memory cluster with random partitions, crashes and loss over ~120 seeds (with and without pre-vote/check-quorum, with and without frequent snapshots), asserting **Election Safety** and **State Machine Safety** on every step. |
| **Real clusters** | 3 real nodes per test (Kestrel, gRPC, fsync): redirects, leader failover, full-cluster restart, concurrent clients, exactly-once HTTP retries, InstallSnapshot to a follower that missed compacted entries, and the CLI end to end. |
| **Deterministic simulation** | `RaftServer` ×5 on a discrete-event scheduler: 8 s of crashes, restarts, partitions, isolated leaders, single cut links, 0–15% loss, duplication, reordering and per-node clock drift, then 3 s of quiet in which the cluster must make progress and converge. Clients record every operation; the history must be **linearizable**. 40 seeds per CI run, 2,000 fresh seeds nightly, 4,000+ checked locally. Any failure replays exactly: `SIM_SEED=1234 dotnet test tests/Kv.Simulation`. |

### Bugs the testing found

1. **A follower's commit index could move backwards** (found by the simulator). The paper's rule is
   *"if leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)"*. With
   reordering, an old AppendEntries carrying a short entry list but a high `leaderCommit` arrives after a
   newer one; that `min` is then *below* the current commit index, and the node handed already-applied
   entries to the state machine a second time. The in-order unit harness could never produce this; the
   simulator hit it on seed 14. Fix: the commit index never decreases; regression test added.
2. **The leader kept streaming entries to a dead follower.** While it was down, optimistic pipelining
   kept queueing AppendEntries for it, and when it came back those stale-but-valid messages caught it
   up, so the snapshot path was never exercised. (This was caught because the end-to-end test asserts that
   InstallSnapshot actually happened.) Fix, as in etcd: a peer that stays silent for an election timeout drops back to
   one probe per heartbeat.
3. **The test harness itself.** Writes still in flight when a simulation ended weren't recorded, so a
   read of such a write looked like a read of a value nobody wrote. They are now recorded as
   *outcome unknown*, as in Jepsen. The checker has known-answer tests of its own, and a negative
   control: with reads that skip ReadIndex, it flags stale reads.

## Benchmarks

On a laptop (Intel i7-10510U, 4 cores / 8 threads, Windows 11), BenchmarkDotNet short job, so treat the
numbers as rough:

| Storage engine | Mean |
|---|---|
| Put, WAL fsync per write | ~450 µs |
| Put, WAL without fsync | ~8 µs |
| Get, hit in an SSTable | ~4 µs |
| Get, miss (bloom filter) | ~55 ns |
| Scan 100 keys | ~35 µs |

| Raft, pure CPU (3 in-memory nodes, no I/O) | Mean |
|---|---|
| Commit one entry (propose → replicate → ack → commit) | ~2.2 µs |
| Commit in batches of 100 | ~1.3 µs / entry |
| ReadIndex leadership-confirmation round | ~1.6 µs |
| Simulate 11 s of a 5-node cluster under chaos | ~25 ms |
| Linearizability-check that run's history | ~0.7 ms |

End to end (`bench/Kv.LoadTest`): 3 nodes in one process with fsync on, 32 concurrent clients, 50% linearizable reads, 100-byte values:

| op | ops/s | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| put | 2,671 | 4.7 ms | 10.9 ms | 16.7 ms |
| get | 2,631 | 5.1 ms | 11.5 ms | 17.5 ms |
| **total** | **5,302** | 4.9 ms | 11.3 ms | 17.1 ms |

Throughput is bounded by fsync, and group commit is what makes it scale with concurrency: the event
loop drains every queued request and persists them with one fsync.

```bash
dotnet run -c Release --project bench/Kv.Benchmarks -- --filter '*'
dotnet run -c Release --project bench/Kv.LoadTest -- --clients 32 --duration 20 --reads 0.5
```

## Design notes and trade-offs

* **Pure Raft core.** Determinism comes from construction: the only randomness is a seeded RNG for election jitter, and time is a `Tick()` call. That is what makes the simulator possible.
* **One-way messages.** Like etcd, the transport sends messages and never waits for replies; a reply is just another message. A slow peer can't block the event loop, and loss is handled by Raft's own retries.
* **Exactly-once writes.** Each write carries `(clientId, seq, ackedSeq)`; the state machine remembers applied sequence numbers per client and forgets those the client has acknowledged (Raft thesis §6.3). This is what makes retrying after a timeout safe, and it is required for linearizability under retries.
* **State machine durability.** Each applied entry is one atomic LSM batch (data + client session + applied index). The state machine's own WAL isn't fsynced: anything lost is re-applied from the fsynced Raft log.
* **Lean LSM.** Two levels, no block cache, no compression. Enough to be correct and reasonably fast; not RocksDB.

## Limitations and stretch goals

* **Cluster membership changes** (joint consensus or single-server changes): out of scope; membership is static configuration.
* Client sessions never expire, so their table grows with the number of distinct clients.
* Snapshots are built and sent from memory; streaming from disk would suit large datasets.
* Leader leases for reads without a heartbeat round, TLS/auth, a block cache and compression, and multi-level compaction are all natural next steps.

## CI / deployment

* `.github/workflows/ci.yml`: build with warnings as errors and run all tests on Ubuntu and Windows; nightly simulation soak on fresh seeds; manual benchmark run.
* `.github/workflows/pages.yml`: publishes the visualizer to GitHub Pages (one-time setup: *Settings → Pages → Source: GitHub Actions*). It rewrites `<base href>` to `/<repo>/`.
