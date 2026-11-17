# P3 Sprint 1 Summary: AgentMem

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Mahek Vora, mbvora |
| **Partner 2** | Jieun Kwon, jieunk |
| **Commit summarized** | `44ba4f9` (Merge PR #1) |

## 1. Sprint goals and status

| **Goal** | **Status** |
|---|---|
| Coordinator with one log, per-key versions, Put/Get/StrongGet/CAS | Done |
| Replication to backups, ack only after all backups have the write | Done |
| View manager with heartbeats, coordinator failover, view-number fencing | Done |
| Fault-injecting transport (drop, delay, duplicate, reorder, partition, node kill) | Done  |
| Tests: kill coordinator (1, 9, 11), CAS race (7), partition old coordinator (3, 9) | Done  |
|Benchmark code|Done for 4 metrics (rest need sprint 2 components)|


## 2. Core component (Goal 1)

Normal-case operation works end to end in Go (`src/`). Each server is the coordinator, a backup, or idle, depending on the latest view it has heard from the view manager. The coordinator gives each write a log index and a per-key version, streams the log to every backup, and acknowledges once all backups have the entry. It decides CAS itself against the latest version, so the log stores only plain "set key to value at version v" entries that replicas apply without re-checking. Reads are served from committed state. On failover the view manager promotes the live backup with the longest log. The new coordinator then fetches every backup's log suffix and adopts the longest. That fetch also moves each backup into the new view, so they reject the old coordinator from then on. Our safety argument relies on one rule: a server can be in view v+1 only if it was in view v. So the new coordinator always holds every acknowledged write, and the backups' logs are always prefixes of each other.

Changes from the proposal:
- **The post-promotion wait also blocks reads.** The proposal had a newly promoted coordinator wait one timeout before acknowledging writes. Without also blocking reads, the old coordinator could answer reads on its lease while the new one answered reads that included newer entries, which breaks linearizability.
- **The coordinator's read check is a lease.** It answers reads only while every backup accepted one of its messages in the current view within `LeaseTimeout`. The post-promotion wait is longer than that lease.

Remaining work:
- State transfer (Partner 1): the coordinator sends its latest checkpoint and the log entries after it to a new or restarted backup. The view manager adds the backup to the view only after it has caught up. The view manager logs view changes to its own WAL before announcing it, so it can recover after a crash. *Currently, removed servers can't rejoin.*
- Durability (Partner 2): the coordinator and the backups append each entry to a WAL before acknowledging it. Backups take periodic checkpoints and truncate the log before them. A restarted backup loads its checkpoint and replays its WAL.
- Exactly-once (Partner 2): a duplicate table holding each client's last Seq and reply. It's updated by log entries, so it's replicated to the backups and survives failover. *Currently, a retried CAS that already succeeded can report failure (false negative).*
- Client cache (Partner 2): the coordinator records which clients cache each key and invalidates them before it acknowledges a write. A client that doesn't ack in time is marked disconnected. Clients clear their cache on a view change or after missing heartbeats.
- Append and Scan (Partner 2): Append takes the same path as Put/CAS. Scan takes the same path as StrongGet.

## 3. Correctness testing (Goal 2)

All faults are injected through an in-memory network (`src/transport`). Requests and replies can be dropped (with probability), duplicated, given random delays that reorder them, split by partitions, or blocked when a node is killed. A cluster harness (`src/systest`) starts the view manager, 3 servers and clients on that network. The tests check properties, not just "no crash":

- **Kill coordinator during a write stream (properties 1, 9, 11).** Four clients write continuously, and the coordinator is killed partway through. Writes resumed about 260 ms after the kill; the test fails if this exceeds the bound of heartbeat timeout + promotion wait + slack (550 ms). We then kill the second coordinator too (f = 2). Every acknowledged write (about 1,700 per run) must still be readable and present in the final coordinator's log.
- **CAS race (property 7).** Eight clients race to CAS each of 20 tasks from version 0, with the coordinator killed mid-race. A second version runs on a network that drops 10% of messages and duplicates and reorders others. For each task, at most one client may be told it won, the key's version must be 1, and the stored value must be the reported winner.
- **Partition old coordinator (properties 3, 9).** The coordinator and two clients are cut off from everyone else. One client keeps writing and must never succeed. The other reads in a tight loop: the old coordinator answers about 250–350 reads per run, and the test requires all of them to come before the new view's first write and within the 100 ms lease, and at least one read to succeed. After the partition heals, the old coordinator must have stepped down and must reject writes.
- **Property 3 checker.** After each test, any two servers' applied logs must be prefixes of each other.

To check that the tests can actually fail, we temporarily disabled the read lease so the old coordinator answered reads forever. The partition test then failed: the old coordinator answered a read 150 ms after the cut, past its 100 ms lease.

Unit tests cover the transport (each fault type), the view manager (failure detection, choosing the longest log, never re-adding a removed server), and the client.

## 4. Performance evaluation (Goal 2)

Metrics: 
1. Read latency p50/p99 for StrongGet, a cache hit (TODO), and a cache miss (TODO)
2. Cache hit rate (TODO)
3. Write latency against the number of backups (0/1/2) and against how many agents cache the key (TODO)
4. Throughput as agents grow from 1 to 64
5. The failover window (crash to first successful write)
6. Recovery time against log length, with and without checkpoints. (TODO)
7. Checkpoint overhead on throughput at different checkpoint intervals (TODO)

Benchmark code status: 
- 4 metrics implemented in `src/systest/bench_test.go`. Run from `src/`: `go test ./systest -run '^$' -bench . -benchtime 2s`
- To simulate a network round trip, every message gets a fixed 1 ms delay each way. We used 1 ms because under WSL2, `time.Sleep` can't sleep much less than that.
- Metrics marked TODO above need Sprint 2 components.

Preliminary results (300 operations each; failover is 5 runs):

| Metric | Result |
|---|---|
| Read(StrongGet) latency | p50 3.1 ms, p99 4.1 ms |
| Write(Put) latency, 0 / 1 / 2 backups | p50 3.0 / 5.8 / 6.1 ms |
| Throughput, 1 -> 32 -> 64 agents | 162 -> 3,400 -> 4,670 ops/s |
| Failover window (kill -> first write) | p50 271 ms (lower bound: DeadTimeout + PromotionWait = 250 ms) |


## 5. Demonstration application (Goal 3)

Not started (planned for after Sprint 2). The demo is a planner, two workers and a critic answering a laptop-buying question through AgentMem. During the run we kill the coordinator, partition a worker and restart a backup, to show CAS task claims, cache invalidation, exactly-once Append and recovery.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| Mahek Vora | Shared types (`31697fe`), fault-injecting transport (`06214a7`), view manager (`e9fe69e`), coordinator/backup server: normal-case replication (`e021d9e`) and failover, fencing and read lease (`803cc00`), minimal client (`d56f117`), cluster harness and Sprint 1 tests (`cf75678`, `b797653`) |
| Jieun Kwon | Client unit tests (`68231be`, `4024861`), benchmark code for 4 metrics (`ae99d38`) |

## 7. Goals for the next sprint

| **Goal** | **Owner** |
|---|---|
| State transfer to a new or restarted backup; view manager re-adds it only after the transfer | Partner 1 |
| View manager WAL, so it can recover after a crash | Partner 1 |
| Client cache with callback invalidation, disconnect handling, cache reset on view change | Partner 2 |
| Backup WAL, checkpoints, log truncation, restart recovery; coordinator WAL before acknowledging | Partner 2 |
| Duplicate table (exactly-once), Append and Scan | Partner 2 |
| Porcupine linearizability checker | Shared |
| Passing tests for properties 2, 4, 5, 6, 8, 10 | Shared |
| Benchmark code for rest of the metrics | Shared |

## 8. Risks and questions for course staff

- **Risk:** the client cache and invalidation must interact correctly with the lease and promotion wait, since stale cached reads across a failover are the hardest case. We plan to pair-program it.
- **Question:** our system tests use an in-memory network inside one process, and a killed server is a stopped object. Is that enough for the evaluation, or should we also run servers as separate processes over TCP and kill them with `kill -9`, as the proposal says?
