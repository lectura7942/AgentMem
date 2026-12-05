# AgentMem

AgentMem is a fault-tolerant shared memory for groups of AI agents.

## Architecture

```
                         ┌─────────────────────────┐
                         │      View Manager        │   saves each view to disk
                         │  (viewmgr/viewmgr.go)    │   before announcing it
                         └─────────────────────────┘
                            ▲ Ping (every 10 ms)          ▲ GetView
                            │ ↳ reply: current View        │ (who is coordinator?)
          ┌─────────────────┼────────────────────┐        │
          │                 │                    │        │
   ┌──────┴───────┐  Replicate (log + commit) ┌──┴────────┴──┐
   │ Coordinator  │ ────────────────────────▶ │   Backup(s)  │
   │  (primary)   │ ◀──────────────────────── │  / Joining   │
   │              │   MatchIndex / LastIndex  │              │
   │  log, kv,    │                           │  log, kv,    │
   │  dup table,  │  FetchLog (on promotion)  │  dup table,  │
   │  cachers     │ ────────────────────────▶ │  WAL on disk │
   │  WAL on disk │  InstallSnapshot (far     │              │
   └──────────────┘   behind joiners)         └──────────────┘
      ▲      │
      │      │ Invalidate(ns, key, version)
      │      ▼
   ┌────────────────┐   Put / CAS / Append / StrongGet / Scan / Get(cache=true)
   │ Clerk (agent)  │ ──────────────────────────────────────────▶ coordinator
   │ local cache,   │   KeepAlive (every 20 ms) renews the cache lease
   │ lease, Seq     │
   └────────────────┘
```

## Summary

Agents read and write key-value data through a client library (the *clerk*). The data is replicated with primary-backup replication: a coordinator (primary) orders all writes, backups keep copies, and a view manager replaces failed servers. Every server also keeps a write-ahead log on disk.

Each key lives in a namespace and is either a plain value or a list. Every key has a version that goes up by one with each write.

| Operation | What it does |
|---|---|
| `Get(ns, key)` | read, served from the client's local cache when possible |
| `StrongGet(ns, key)` | read that always goes to the coordinator (linearizable) |
| `Put(ns, key, value)` | write; returns the key's new version |
| `CAS(ns, key, expectedVersion, value)` | write only if the version matches (`0` means "only if missing"); agents use it to claim tasks |
| `Append(ns, key, value)` | add an item to a list key; returns the item's index |
| `Scan(ns, prefix)` | every key in a namespace with that prefix |

Agents cache what they read, so repeated reads don't need a network round trip. The coordinator remembers which clients cache each key and invalidates those caches before it acknowledges a write. So a cached read is never older than the last acknowledged write, except on a client that is cut off from the coordinator. That client stops using its cache within `CacheLease` (100 ms).

## Failure model and guarantees

AgentMem handles these failures:

- **Server crashes (crash-stop).** A server's disk survives the crash. The view manager removes the dead server, and if it was the coordinator, it promotes a backup. A restarted server replays its log and checkpoint, then catches up from the coordinator's log or a snapshot.
- **All servers crash at once.** Every acknowledged write is on disk on every server, so a full restart loses nothing.
- **View manager crash.** The current view keeps serving. Failover waits until the view manager restarts from its saved view.
- **Unreliable network.** Messages can be dropped, duplicated, delayed or reordered, and the network can be partitioned (including a coordinator cut off from only the view manager).

It does not handle Byzantine faults, disk corruption, or clocks that drift by more than 50 ms within one `PromotionWait` window. While the view manager is down, a coordinator crash stops progress until the view manager comes back.

The 11 properties AgentMem guarantees under these failures are listed in Section 4 (Specification) of the [proposal](<docs/P3 Proposal (from Gradescope).pdf>). The property numbers in the Tests table below refer to that list.

## Project structure

All Go code is in `src/` (module `agentmem`).

```
demo/run.sh                  runs the demo and writes its replay
docs/                        proposal and sprint 1 and 2 summaries
src/
├── common/types.go          shared types: View, log Entry, RPC messages, Snapshot, Timing
├── client/client.go         clerk: retries, sequence numbers, cache, lease, invalidation handler
├── server/
│   ├── server.go            server state, roles, write path, Get/Put/CAS/Append/Scan, duplicate table
│   ├── replicate.go         coordinator → backup replication
│   ├── activate.go          promotion: fetch backup logs, adopt the longest, PromotionWait, read lease
│   ├── cache.go             cache invalidation, disconnect epochs, KeepAlive
│   ├── storage.go           write-ahead log: framing, CRC, torn-tail replay, atomic file replace
│   ├── checkpoint.go        periodic checkpoint and log truncation
│   └── snapshot.go          snapshot format, state transfer to a far-behind server, StateHash
├── viewmgr/
│   ├── viewmgr.go           failure detection, promotion, adding new servers as backups
│   └── storage.go           saves each view to disk before announcing it
├── transport/sim.go         in-memory network with fault injection (drop, duplicate, delay, partition)
└── systest/
    ├── cluster.go           test harness: cluster on the simulated network, Kill/Restart, checkers
    ├── linearizability.go   Porcupine model and history recorder
    ├── *_test.go            system tests and benchmarks (below)
    ├── demo_test.go         the demo scenario
    └── demo_template.html   page template for the demo replay
```

**Distributed component.** `server/`, `viewmgr/` and `client/`, with the shared types in `common/`.

**Test infrastructure.** `transport/sim.go` is the simulated network that injects faults. `systest/cluster.go` starts a cluster on it, kills and restarts servers, and checks state across servers. `systest/linearizability.go` records operation histories and checks them with Porcupine.

### Tests

Unit tests are next to the code they test (`client/`, `server/`, `transport/`, `viewmgr/`). System tests are in `systest/`:

| File | What it tests | Properties |
|---|---|---|
| `sprint1_test.go` | basic operations, killing the coordinator during writes, CAS races, partitioned old coordinator | 1, 3, 7, 9, 11 |
| `sprint2_test.go` | exactly-once writes on a lossy network and across failover; Append and Scan | 8 |
| `cache_test.go` | invalidation before ack, cut-off and unreachable cachers, cache reset on view change | 4, 5, 6 |
| `linearizable_test.go` | random faults while clients run, then a Porcupine check | 2, 9 |
| `linearizability_test.go` | unit test of the Porcupine model itself | – |
| `durability_test.go` | recovery from the write-ahead log and checkpoints | 1, 10 |
| `fullrestart_test.go` | every server crashes during writes and restarts | 1 |
| `recovery_test.go` | a recovered server matches one that never crashed | 10 |
| `rejoin_test.go` | a restarted server rejoins by log or snapshot and drops uncommitted entries | 3, 10 |
| `vmcrash_test.go` | the view manager crashes and restarts | 11 |

### Benchmarks

`systest/bench_test.go` measures read and write latency, throughput as the number of agents grows, cache hit rate, invalidation fan-out, checkpoint overhead and the failover window. `server/bench_test.go` measures recovery and checkpoint time on a single server.

### Running tests and benchmarks

Requires Go 1.22 or later. Run everything from `src/`.

```bash
go test ./...                                              # all unit and system tests
go test ./systest -run TestLinearizableUnderFaults -v      # one test
go test ./systest -run '^$' -bench Throughput -benchtime 300x
go test ./server  -run '^$' -bench 'Recovery|Checkpoint$' -benchtime 20x
```

## Demo

A planner and two workers share a purchase budget through AgentMem. The planner updates a budget item while a worker has it cached, and the update is acknowledged only after the worker's cached copy is invalidated. Then the coordinator crashes in the middle of a write. A backup takes over, and the planner's retried write is applied exactly once. The old coordinator then restarts from its disk and rejoins as a backup, and the demo checks that all servers end in the same state.

The demo runs the real servers, view manager and clients on the simulated network, and writes a replay of the run (`demo/demo.html`) that shows, step by step, each server's role, its state in memory, its WAL on disk, and each agent's cache. The replay is generated by each run and is not committed.

From the repository root, run:

```bash
demo/run.sh
```
