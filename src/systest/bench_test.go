package systest

// Benchmarks for the metrics:
// - Read (StrongGet) latency
// - Write latency vs number of backups
// - Throughput vs number of agents
// - Failover unavailability window
// - Read latency for a cache hit and a cache miss
// - Cache hit rate vs the share of reads
// - Write latency vs invalidation fan-out (agents caching the key)
// Run with:
//	go test ./systest -run '^$' -bench . -benchtime 2s

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
	"agentmem/transport"
)

// benchHopDelay is added to every message in each direction, so one RPC costs
// about 2*benchHopDelay instead of an in-memory function call.
// It is 1ms because time.Sleep can't go much shorter on our machines: under WSL2,
// Sleep(200µs) actually takes ~1.4ms, while Sleep(1ms) takes ~1.35ms
const benchHopDelay = time.Millisecond

// === Helpers ===

// latencies collects per-operation durations so a benchmark can report percentiles
type latencies struct {
	mux     sync.Mutex      // Lock to protect samples. Agents in throughput benchmarks add concurrently
	samples []time.Duration // One duration per operation
}

func (l *latencies) add(d time.Duration) {
	l.mux.Lock()
	defer l.mux.Unlock()
	l.samples = append(l.samples, d)
}

// percentile returns the p-th percentile (0 < p <= 100) using the nearest-rank method
func (l *latencies) percentile(p float64) time.Duration {
	l.mux.Lock()
	defer l.mux.Unlock()
	if len(l.samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), l.samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := int(float64(len(sorted))*p/100+0.5) - 1 // nearest rank, as a 0-based index
	rank = max(0, min(rank, len(sorted)-1))
	return sorted[rank]
}

// report adds p50 and p99 to the benchmark output in the given unit. eg) unit "us" prints "p50-us"
func (l *latencies) report(b *testing.B, scale time.Duration, unit string) {
	b.ReportMetric(float64(l.percentile(50))/float64(scale), "p50-"+unit)
	b.ReportMetric(float64(l.percentile(99))/float64(scale), "p99-"+unit)
}

// newBenchCluster starts n servers with benchHopDelay on every message and waits until the coordinator answers writes
func newBenchCluster(b *testing.B, n int) *Cluster {
	c := NewCluster(b, n, 1)
	c.Net.SetFaults(transport.Faults{MinDelay: benchHopDelay, MaxDelay: benchHopDelay})
	c.WaitServing(2 * time.Second)
	return c
}

// === Read Latency ===

// BenchmarkReadLatency measures StrongGet, which always goes to the coordinator, and a cached Get
// when it hits (served locally) and when it misses (the key was just invalidated by a write).
func BenchmarkReadLatency(b *testing.B) {
	b.Run("StrongGet", func(b *testing.B) {
		c := newBenchCluster(b, 3)
		ck := c.Clerk("reader")
		if _, err := ck.Put("notes", "budget", []byte("2000")); err != nil {
			b.Fatalf("setup Put: %v", err)
		}
		var lat latencies

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			start := time.Now()
			if _, _, err := ck.StrongGet("notes", "budget"); err != nil {
				b.Fatalf("StrongGet: %v", err)
			}
			lat.add(time.Since(start))
		}
		b.StopTimer()
		lat.report(b, time.Microsecond, "us")
	})

	b.Run("CachedGet-hit", func(b *testing.B) {
		c := newBenchCluster(b, 3)
		ck := c.Clerk("reader")
		if _, err := ck.Put("notes", "budget", []byte("2000")); err != nil {
			b.Fatalf("setup Put: %v", err)
		}
		if _, _, err := ck.Get("notes", "budget"); err != nil { // fills the cache
			b.Fatalf("setup Get: %v", err)
		}
		var lat latencies

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			start := time.Now()
			if _, _, err := ck.Get("notes", "budget"); err != nil {
				b.Fatalf("Get: %v", err)
			}
			lat.add(time.Since(start))
		}
		b.StopTimer()
		lat.report(b, time.Microsecond, "us")
		hits, misses := ck.CacheStats()
		b.ReportMetric(100*float64(hits)/float64(hits+misses), "hit-%")
	})

	b.Run("CachedGet-miss", func(b *testing.B) {
		c := newBenchCluster(b, 3)
		reader, writer := c.Clerk("reader"), c.Clerk("writer")
		var lat latencies

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer() // a write from another agent invalidates the reader's copy (not timed)
			if _, err := writer.Put("notes", "budget", []byte(fmt.Sprint(i))); err != nil {
				b.Fatalf("Put: %v", err)
			}
			b.StartTimer()
			start := time.Now()
			if _, _, err := reader.Get("notes", "budget"); err != nil {
				b.Fatalf("Get: %v", err)
			}
			lat.add(time.Since(start))
		}
		b.StopTimer()
		lat.report(b, time.Microsecond, "us")
	})
}

// === Cache Hit Rate ===

// BenchmarkCacheHitRate runs a synthetic agent workload: 8 agents read and write 20 shared keys, with
// reads (cached Get) making up the given share of operations. A write invalidates every other agent's copy
// of the key, so the hit rate falls as writes grow. Reports the hit rate and total throughput.
func BenchmarkCacheHitRate(b *testing.B) {
	for _, readPct := range []int{50, 90, 99} {
		b.Run(fmt.Sprintf("reads=%d%%", readPct), func(b *testing.B) {
			c := newBenchCluster(b, 3)
			const agents, keys = 8, 20
			clerks := make([]*client.Clerk, agents)
			for a := range clerks {
				clerks[a] = c.Clerk(fmt.Sprintf("agent%d", a))
			}
			for k := 0; k < keys; k++ {
				if _, err := clerks[0].Put("notes", fmt.Sprintf("k%d", k), []byte("v")); err != nil {
					b.Fatalf("setup Put: %v", err)
				}
			}
			// Warm every agent's cache, so the cold first read of each key doesn't count as a miss,
			// and count only the hits and misses of the timed run.
			var baseHits, baseMisses uint64
			for _, ck := range clerks {
				for k := 0; k < keys; k++ {
					if _, _, err := ck.Get("notes", fmt.Sprintf("k%d", k)); err != nil {
						b.Fatalf("warm-up Get: %v", err)
					}
				}
				h, m := ck.CacheStats()
				baseHits, baseMisses = baseHits+h, baseMisses+m
			}
			var next atomic.Int64
			var wg sync.WaitGroup

			b.ResetTimer()
			for a := range clerks {
				wg.Add(1)
				go func(a int) {
					defer wg.Done()
					rng := rand.New(rand.NewSource(int64(a)))
					for {
						i := next.Add(1)
						if i > int64(b.N) {
							return
						}
						k := fmt.Sprintf("k%d", rng.Intn(keys))
						var err error
						if rng.Intn(100) < readPct {
							_, _, err = clerks[a].Get("notes", k)
						} else {
							_, err = clerks[a].Put("notes", k, []byte(fmt.Sprint(i)))
						}
						if err != nil {
							b.Errorf("agent%d: %v", a, err)
							return
						}
					}
				}(a)
			}
			wg.Wait()
			b.StopTimer()

			var hits, misses uint64
			for _, ck := range clerks {
				h, m := ck.CacheStats()
				hits, misses = hits+h, misses+m
			}
			hits, misses = hits-baseHits, misses-baseMisses
			b.ReportMetric(100*float64(hits)/float64(max(1, hits+misses)), "hit-%")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
		})
	}
}

// === Invalidation Fan-out ===

// BenchmarkInvalidationFanout measures Put latency vs the number of agents caching the key. The coordinator
// invalidates every cacher before acknowledging the write; the invalidations go out in parallel, so the cost
// should grow slowly with fan-out. Before each timed Put the cachers read the key again (not timed), since
// an invalidation removes them from the key's callback list.
func BenchmarkInvalidationFanout(b *testing.B) {
	for _, cachers := range []int{0, 1, 4, 16, 64} {
		b.Run(fmt.Sprintf("cachers=%d", cachers), func(b *testing.B) {
			c := newBenchCluster(b, 3)
			writer := c.Clerk("writer")
			if _, err := writer.Put("notes", "budget", []byte("2000")); err != nil {
				b.Fatalf("setup Put: %v", err)
			}
			readers := make([]*client.Clerk, cachers)
			for r := range readers {
				readers[r] = c.Clerk(fmt.Sprintf("cacher%d", r))
			}
			recache := func() {
				var wg sync.WaitGroup
				for _, r := range readers {
					wg.Add(1)
					go func(r *client.Clerk) {
						defer wg.Done()
						if _, _, err := r.Get("notes", "budget"); err != nil {
							b.Errorf("cacher Get: %v", err)
						}
					}(r)
				}
				wg.Wait()
			}
			var lat latencies

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				recache()
				b.StartTimer()
				start := time.Now()
				if _, err := writer.Put("notes", "budget", []byte(fmt.Sprint(i))); err != nil {
					b.Fatalf("Put: %v", err)
				}
				lat.add(time.Since(start))
			}
			b.StopTimer()
			lat.report(b, time.Microsecond, "us")
		})
	}
}

// === Write Latency ===

// BenchmarkWriteLatency measures Put latency as backups are added. A write is acknowledged only after every backup has it,
// so each backup adds a replication round trip that runs in parallel with the others
func BenchmarkWriteLatency(b *testing.B) {
	for _, backups := range []int{0, 1, 2} {
		b.Run(fmt.Sprintf("backups=%d", backups), func(b *testing.B) {
			c := newBenchCluster(b, backups+1) // The coordinator plus the backups
			ck := c.Clerk("writer")
			value := []byte("finding")
			var lat latencies

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := time.Now()
				if _, err := ck.Put("findings", fmt.Sprintf("k%d", i), value); err != nil {
					b.Fatalf("Put: %v", err)
				}
				lat.add(time.Since(start))
			}
			b.StopTimer()
			lat.report(b, time.Microsecond, "us")
		})
	}
}

// === Checkpoint overhead ===

// BenchmarkCheckpointOverhead measures Put throughput at different checkpoint
// intervals (every=0 is checkpoints off, the baseline). Each checkpoint
// encodes the whole applied state, writes it, and rewrites the WAL, all while
// holding the server's lock, so shorter intervals cost throughput and show
// up in tail latency (the writes that wait behind a checkpoint).
//
// It runs with fsync on (the real configuration) and off. With fsync on,
// every write already pays an fsync under the same lock, which hides most of
// a checkpoint's cost; with it off, the checkpoint's own cost shows. For the
// cost of a single checkpoint, see BenchmarkCheckpoint in package server.
//
// 16 agents write over a fixed set of 1000 keys, preloaded before the timer
// starts, so every checkpoint encodes a state of the same size. checkpoints
// is how many the coordinator took during the timed run; run long enough
// (e.g. -benchtime 3000x) that the largest interval fires several times.
func BenchmarkCheckpointOverhead(b *testing.B) {
	for _, fsync := range []bool{true, false} {
		for _, every := range []uint64{0, 100, 1000} {
			b.Run(fmt.Sprintf("fsync=%v/every=%d", fsync, every), func(b *testing.B) {
				benchCheckpointOverhead(b, every, !fsync)
			})
		}
	}
}

func benchCheckpointOverhead(b *testing.B, every uint64, noSync bool) {
	const agents, keys = 16, 1000
	value := make([]byte, 64)
	c := NewClusterWithOptions(b, 3, 1, ClusterOptions{CheckpointEvery: every, NoSync: noSync})
	c.WaitServing(2 * time.Second)
	clerks := make([]*client.Clerk, agents)
	for a := range clerks {
		clerks[a] = c.Clerk(fmt.Sprintf("agent%d", a))
	}

	// Preload the keys concurrently and without the hop delay, so only the
	// timed run is slowed down by it.
	var load sync.WaitGroup
	for a := range clerks {
		load.Add(1)
		go func(a int) {
			defer load.Done()
			for k := a; k < keys; k += agents {
				if _, err := clerks[a].Put("notes", fmt.Sprintf("k%d", k), value); err != nil {
					b.Errorf("preload Put: %v", err) // Fatalf may only be called from the benchmark goroutine
					return
				}
			}
		}(a)
	}
	load.Wait()
	if b.Failed() {
		return
	}
	c.Net.SetFaults(transport.Faults{MinDelay: benchHopDelay, MaxDelay: benchHopDelay})
	coord := c.Servers[c.View().Primary]
	startLog := coord.Status().LogStart

	var lat latencies
	var next atomic.Int64 // index of the next operation; agents share b.N operations
	var wg sync.WaitGroup
	b.ResetTimer()
	for a := range clerks {
		wg.Add(1)
		go func(a int) {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > int64(b.N) {
					return
				}
				start := time.Now()
				if _, err := clerks[a].Put("notes", fmt.Sprintf("k%d", i%keys), value); err != nil {
					b.Errorf("agent%d Put: %v", a, err)
					return
				}
				lat.add(time.Since(start))
			}
		}(a)
	}
	wg.Wait()
	b.StopTimer()

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	lat.report(b, time.Microsecond, "us")
	checkpoints := 0.0
	if every > 0 {
		checkpoints = float64(coord.Status().LogStart-startLog) / float64(every)
	}
	b.ReportMetric(checkpoints, "checkpoints")
}

// === Throughput ===

// BenchmarkThroughput measures total Put throughput as concurrent agents grow from 1 to 64.
// Agents write distinct keys, so the result shows the coordinator's write path, not CAS contention
func BenchmarkThroughput(b *testing.B) {
	for _, agents := range []int{1, 2, 4, 8, 16, 32, 64} {
		b.Run(fmt.Sprintf("agents=%d", agents), func(b *testing.B) {
			c := newBenchCluster(b, 3)
			clerks := make([]*client.Clerk, agents)
			for a := range clerks {
				clerks[a] = c.Clerk(fmt.Sprintf("agent%d", a))
				// Warm up so the timed loop doesn't include finding the coordinator
				if _, err := clerks[a].Put("_", clerks[a].ID(), []byte("x")); err != nil {
					b.Fatalf("warm-up Put: %v", err)
				}
			}
			value := []byte("finding")
			var lat latencies
			var next atomic.Int64 // Index of the next operation. Agents share b.N operations
			var wg sync.WaitGroup

			b.ResetTimer()
			for a := range clerks {
				wg.Add(1)
				go func(a int) {
					defer wg.Done()
					for {
						i := next.Add(1)
						if i > int64(b.N) {
							return
						}
						start := time.Now()
						if _, err := clerks[a].Put("findings", fmt.Sprintf("a%d-%d", a, i), value); err != nil {
							b.Errorf("agent%d Put: %v", a, err) // Fatalf may only be called from the benchmark goroutine
							return
						}
						lat.add(time.Since(start))
					}
				}(a)
			}
			wg.Wait()
			b.StopTimer()

			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			lat.report(b, time.Microsecond, "us")
		})
	}
}

// === Failover Window ===

// BenchmarkFailoverWindow measures how long writes are unavailable after the coordinator crashes:
// the time from the kill to the first successful write. Each iteration starts a fresh 3-server cluster
// (not timed), so ns/op is the mean window. Property 11 bounds it by DeadTimeout + one view change + PromotionWait
func BenchmarkFailoverWindow(b *testing.B) {
	var lat latencies
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		c := newBenchCluster(b, 3)
		ck := c.Clerk("writer")
		if _, err := ck.Put("notes", "budget", []byte("2000")); err != nil { // ck learns the coordinator
			b.Fatalf("setup Put: %v", err)
		}
		old := c.View().Primary

		b.StartTimer()
		killAt := time.Now()
		c.Kill(old)
		// Put retries inside the clerk until the new coordinator acknowledges it
		_, err := ck.Put("notes", "budget", []byte("1500"))
		window := time.Since(killAt)
		b.StopTimer()

		if err != nil {
			b.Fatalf("no write succeeded after killing %s: %v", old, err)
		}
		if v := c.View(); v.Primary == old {
			b.Fatalf("write succeeded but %s is still coordinator in view %d", old, v.Num)
		}
		lat.add(window)
		c.Shutdown()
	}
	lat.report(b, time.Millisecond, "ms")
	t := common.DefaultTiming()
	b.ReportMetric(float64(t.DeadTimeout+t.PromotionWait)/float64(time.Millisecond), "bound-ms") // Lower part of the property 11 bound, for comparison
}
