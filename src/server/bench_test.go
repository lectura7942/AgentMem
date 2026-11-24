package server

import (
	"fmt"
	"testing"
	"time"

	"agentmem/common"
)

// Benchmark: recovery time vs log length.
//
// How long a server takes to restart (NewWithOptions on its data directory)
// as its log grows, in two ways:
//
//   - wal: the whole log is in the WAL and is replayed entry by entry.
//   - snapshot+wal: everything but the last 100 entries is in a snapshot
//     file (the state-transfer format, which checkpoints will reuse), and
//     only those 100 entries are replayed from the WAL.
//
// The workload is 1000 plain keys with 64-byte values, plus one list that
// every tenth entry appends to.
//
// Run with:
//
//	go test ./server -run '^$' -bench Recovery -benchtime 5x

const benchTail = 100 // entries left in the WAL after a snapshot

func benchEntry(i uint64) common.Entry {
	e := common.Entry{
		Index: i, View: 1, Kind: common.OpSet, NS: "notes",
		Key:   fmt.Sprintf("k%d", i%1000),
		Value: []byte(fmt.Sprintf("%064d", i)), Version: i/1000 + 1,
		ClientID: fmt.Sprintf("c%d", i%16), Seq: i,
	}
	if i%10 == 0 {
		e.Kind, e.NS, e.Key, e.Version = common.OpAppend, "findings", "f", i/10
	}
	return e
}

// buildWAL writes entries from..to (inclusive) and a commit record for to
// into dir's WAL, continuing from base.
func buildWAL(b *testing.B, dir string, base, from, to uint64) {
	b.Helper()
	w, _, err := openWALFrom(dir, base)
	if err != nil {
		b.Fatal(err)
	}
	for i := from; i <= to; i++ {
		w.addEntry(benchEntry(i))
		if i%4096 == 0 {
			if err := w.flush(false); err != nil {
				b.Fatal(err)
			}
		}
	}
	w.addCommit(to)
	if err := w.flush(true); err != nil {
		b.Fatal(err)
	}
	w.close()
}

// recover restarts a server on dir and checks it applied want entries.
func recoverOnce(b *testing.B, dir string, want uint64) {
	s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir})
	if err != nil {
		b.Fatal(err)
	}
	if st := s.Status(); st.Applied != want {
		b.Fatalf("recovered %d entries; want %d", st.Applied, want)
	}
	s.Kill()
}

func BenchmarkRecovery(b *testing.B) {
	for _, n := range []uint64{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("wal/entries=%d", n), func(b *testing.B) {
			dir := b.TempDir()
			buildWAL(b, dir, 0, 1, n)
			b.ResetTimer()
			start := time.Now()
			for i := 0; i < b.N; i++ {
				recoverOnce(b, dir, n)
			}
			b.ReportMetric(float64(time.Since(start).Milliseconds())/float64(b.N), "ms/recovery")
		})

		b.Run(fmt.Sprintf("snapshot+wal/entries=%d", n), func(b *testing.B) {
			// Build the state at n-benchTail, save it as a snapshot, then
			// put only the last benchTail entries in a fresh WAL.
			src, dir := b.TempDir(), b.TempDir()
			snapAt := n - benchTail
			buildWAL(b, src, 0, 1, snapAt)
			s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: src})
			if err != nil {
				b.Fatal(err)
			}
			s.mu.Lock()
			snap := s.snapshotLocked()
			s.mu.Unlock()
			s.Kill()
			if err := writeSnapshotFile(dir, snap); err != nil {
				b.Fatal(err)
			}
			buildWAL(b, dir, snapAt, snapAt+1, n)

			b.ResetTimer()
			start := time.Now()
			for i := 0; i < b.N; i++ {
				recoverOnce(b, dir, n)
			}
			b.ReportMetric(float64(time.Since(start).Milliseconds())/float64(b.N), "ms/recovery")
		})
	}
}
