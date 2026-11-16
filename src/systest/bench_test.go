package systest

// Benchmarks for the metrics:
// - Read (StrongGet) latency
// - Write latency vs number of backups
// - Throughput vs number of agents
// - Failover unavailability window
// - TODO:Cache hit rate
// - TODO: invalidation fan-out
// Run with:
//	go test ./systest -run '^$' -bench . -benchtime 2s

import (
	"fmt"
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

// BenchmarkReadLatency measures StrongGet, which always goes to the coordinator.
// TODO: add cache hit metric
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
