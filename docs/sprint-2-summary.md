# P3 Sprint 2 Summary: AgentMem

| **Sprint** | 2 |
|---|---|
| **Partner 1** | Mahek Vora, mbvora |
| **Partner 2** | Jieun Kwon, jieunk |
| **Commit summarized** | `6b7f4d8` (Merge PR #5) |

## 1. Sprint goals and status

| **Goal** | **Status** |
|---|---|
| State transfer to a new or restarted backup; view manager re-adds it only after the transfer | Done |
| View manager WAL, so it can recover after a crash | Done |
| Client cache with callback invalidation, disconnect handling, cache reset on view change | Done |
| Backup WAL, checkpoints, log truncation, restart recovery; coordinator WAL before acknowledging | Done |
| Duplicate table (exactly-once), Append and Scan | Done |
| Porcupine linearizability checker | Done |
| Passing tests for properties 2, 4, 5, 6, 8, 10 | Done |
| Benchmark code for the remaining metrics | Done |
| Passing test for property 1b (kill all servers, then restart) | Done |

## 2. Core component (Goal 1)

All core components work end to end. Key design decisions this sprint:

- The duplicate table is built by applying log entries. Every replica already holds it, so exactly-once survives failover with no extra state to transfer. The coordinator also tracks writes that are logged but not yet committed. A retry that arrives before the original commits (or at a new coordinator that inherited the entry) waits for it instead of being logged twice.
- Every server, coordinator included, fsyncs each entry to its WAL before it counts as stored. Acknowledged writes survive even if all servers crash.
- Servers checkpoint periodically (keys plus duplicate table) and drop the covered log entries. Recovery time then depends on the checkpoint interval, not on log length.
- A restarted server rejoins as `joining`. It first drops uncommitted entries from before the crash. The coordinator then catches it up from the log, or with a snapshot if those entries were already dropped. The view manager makes it a backup only once it holds every committed entry, so a server with a stale log is never promoted or counted toward a write's acks.
- The view manager saves each view to disk before announcing it, so it can recover after a crash.

Changes from the proposal:

- The client renews its cache lease, instead of relying on coordinator heartbeats. It sends KeepAlives and trusts its cache until CacheLease after the send time of the last one answered, so message delays can only shorten the lease. The coordinator answers KeepAlives only while its own read lease holds. We raised PromotionWait from 150 to 250 ms (> LeaseTimeout + CacheLease) so a new coordinator outlasts every lease the old one granted.
- A client that misses an invalidation is marked disconnected by bumping its `disconnect epoch` at the coordinator. Every KeepAlive and cached Get reply carries the epoch, so the client clears its cache as soon as it reconnects, rather than serving stale values until its lease runs out.
- A key is either a plain value or a list, and using it as the other type is refused. This keeps a key's version unambiguous: Append returns the item's index, which is the list's version.
- A server restarted from disk also waits PromotionWait before serving, not only a newly promoted one, even when it returns into view 1. After a full restart, its earlier incarnation may have coordinated that same view and granted leases it no longer remembers.

## 3. Correctness testing (Goal 2)

All faults are injected through the in-memory transport (drop, duplicate, delay/reorder, partition) and by killing servers and the view manager, which restart on their own data directories. Each test checks a property from the specification. 
- Linearizability (property 2): a Porcupine model of Put/StrongGet/CAS/Append/Scan checks histories recorded on a lossy network (drops, duplicates, reordering) while a nemesis crashes and restarts the coordinator or a backup and partitions the coordinator. A second test cuts the coordinator off from the view manager only.
- Cache (properties 4, 5, 6): a Get after an acknowledged Put must see it; a partitioned agent serves stale data for at most CacheLease; no agent serves a value cached in an older view. 
- Exactly-once (property 8): with 30% of replies dropped and requests duplicated, the i-th write must return version/index i, including when a retry crosses a failover. 
- Recovery (property 10): a server rebuilt from WAL, checkpoint + WAL, or snapshot transfer must have the same StateHash (keys, lists, duplicate table) as a server that never crashed, at the same log index.
- Rejoin and state transfer (properties 3, 10): a restarted backup rejoins as `joining`, catches up from the log or, when far behind, by snapshot. It then holds every acknowledged write alone after the other two servers are killed. A partitioned old coordinator drops its uncommitted entries when it rejoins.
- View manager crash: while it is down, reads and writes continue in the current view, and no failover happens. After it restarts, it continues from the saved view, never reuses a view number, and fails over, with writes resuming within DeadTimeout + PromotionWait plus slack.
- Durability at full restart (property 1b): all servers crash mid-stream and restart, with checkpoints on and off. Every acknowledged write must survive and apply exactly once.

To check that the tests can actually fail, we broke the code on purpose. For example, we made backups skip their WAL write to check the WAL recovery test. We left the duplicate table out of checkpoints to check for checkpoint recovery test. With the duplicate table disabled, Porcupine reports a non-linearizable history. With the read lease and step-down both removed, the view-manager cut-off test fails. Without dropping stale uncommitted entries on rejoin, the stale-entry test fails. Without saving views to disk, the view manager restart tests fail.

New unit tests cover WAL replay and torn-tail handling, checkpoint and snapshot recovery, StateHash, and the view manager's saved views.

## 4. Performance evaluation (Goal 2)

Every message gets a fixed 1 ms delay each way, and every write is fsynced unless marked "fsync off". We ran the benchmarks on two machines: WSL2, where fsync is slow (about 7 ms), and an Apple M2 Mac running macOS, where it takes about 2.9 ms. Comparisons within a column matter more than absolute values.

Preliminary results:

| Metric | WSL2 | macOS (M2) |
|---|---|---|
| Read latency p50 (p99): cache hit / cache miss / StrongGet | 0.18 µs (0.43) / 2.9 ms (4.6) / 2.6 ms (4.1) | 0.17 µs (0.25) / 2.3 ms (2.5) / 2.3 ms (2.5) |
| Cache hit rate at 50 / 90 / 99% reads | 21 / 62 / 100% | 21 / 76 / 100% |
| Write latency p50 (p99): 0 / 1 / 2 backups | 10.6 (13.6) / 22.6 (30.8) / 23.8 (29.7) ms | 5.9 (7.8) / 11.0 (12.4) / 12.0 (15.4) ms |
| Write latency p50 (p99): 0 / 16 / 64 agents caching the key | 22.9 (38.5) / 26.1 (34.1) / 29.6 (48.4) ms | 12.7 (15.1) / 15.2 (18.3) / 16.2 (22.9) ms |
| Throughput, 1 / 8 / 16 agents | 41 / 111 / 76 ops/s (32 and 64 agents: Puts exceed the 5 s client timeout) | 82 / 230 / 287 ops/s (32 / 64 agents: 315 / 80 ops/s; p99 at 64 agents is 2.5 s) |
| Failover window (kill to first write) | p50 414 ms, p99 435 ms (lower bound DeadTimeout + PromotionWait = 350 ms) | p50 378 ms, p99 395 ms |
| Recovery at 100k entries: WAL only / checkpoint every 1k (worst case) | 167 ms / 12.6 ms | 179 ms / 7.5 ms |
| One checkpoint, 1k / 100k keys: fsync on | 27 ms / 215 ms | 18 ms / 110 ms |
| One checkpoint, 1k / 100k keys: fsync off | 1.9 ms / 136 ms | 1.1 ms / 79 ms |
| Throughput change, checkpoint every 100 / 1,000 (30 / 2 checkpoints in 3,000 writes): fsync on | not significant / not significant (baseline 122 ops/s) | −16.5% / not significant (baseline 267 ops/s) |
| Throughput change, checkpoint every 100 / 1,000 (30 / 2 checkpoints in 3,000 writes): fsync off | −10% / −9% (baseline 1,899 ops/s); p99 +45% / +25% | −7.7% / −1.7% (baseline 2,350 ops/s); p99 +42% / +29% |

The checkpoint rows are medians of 5 runs on each machine, compared with benchstat. A change counts only if p < 0.05. On macOS, every-100 has p = 0.008 both with and without fsync, and every-1,000 has p = 0.84 with fsync and p = 0.016 without.

Compared with Sprint 1 (measured on WSL2), writes are about 4× slower (6.1 to 24 ms at 2 backups) because the coordinator and each backup now fsync every entry before it counts. Throughput falls the most: in Sprint 1 it reached 4,670 ops/s at 64 agents, and now it peaks near 110 ops/s on WSL2 (315 ops/s at 32 agents on macOS, then drops to 80 at 64), because each fsync happens while holding the server lock, so writes are serialized. The failover window grew from 271 ms because PromotionWait went from 150 to 250 ms.

Run from `src/`:
```bash
go test ./systest -run '^$' -bench 'ReadLatency|CacheHitRate|InvalidationFanout|WriteLatency|Throughput|FailoverWindow' -benchtime 300x   # cluster metrics
go test ./systest -run '^$' -bench CheckpointOverhead -benchtime 3000x -count 5 > ckpt.txt && benchstat -col /every ckpt.txt   # checkpoint throughput cost; medians of 5 runs, p < 0.05
go test ./server  -run '^$' -bench 'Recovery|Checkpoint$' -benchtime 20x     # recovery, checkpoint cost
```

## 5. Demonstration application (Goal 3)

Not started. The demo is a planner, two workers and a critic answering a laptop-buying question through AgentMem. During the run we kill the coordinator, partition a worker and restart a backup, to show CAS task claims, cache invalidation, exactly-once Append and recovery. We use scripted agents.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| Mahek Vora | Rejoin protocol and state transfer by snapshot; recovery test (property 10); view manager persistence and crash tests; Porcupine linearizability tests; recovery-time and cache benchmarks |
| Jieun Kwon | Duplicate table; Append and Scan; client cache with callback invalidation, keep-alive leases and failover safety; WAL and restart recovery; periodic checkpoints and log truncation; checkpoint benchmarks; full-restart test |

## 7. Goals for the next sprint

| **Goal** | **Owner** |
|---|---|
| Full randomized failure-injection suite | Shared |
| Demo app | Shared |
| Benchmark plots and final numbers | Shared |

## 8. Risks and questions for course staff

- **Risk:** writes slow down sharply under load. Each fsync happens while holding the server lock, so writes are serialized. At 32 and 64 agents on WSL2, Puts take longer than the 5 s client timeout. On macOS, throughput drops from 315 ops/s at 32 agents to 80 at 64, with p99 at 2.5 s. The demo uses only four agents, so it is not at risk, but the throughput benchmark cannot report 32 and 64 agents on WSL2.
- **Question:** should we aim to recover the write performance we lost to durability? Fsyncing every entry before it counts made writes about 4× slower than in Sprint 1, and throughput now peaks near 110 ops/s instead of 4670. One idea is batching several entries per fsync (group commit), but that changes the write path late in the project. Or is it enough to explain this as cost of durability?
