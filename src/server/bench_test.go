package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

// recover restarts a server on dir and checks it applied want entries. It
// returns the server's status after recovery.
func recoverOnce(b *testing.B, dir string, want uint64) Status {
	s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir})
	if err != nil {
		b.Fatal(err)
	}
	st := s.Status()
	if st.Applied != want {
		b.Fatalf("recovered %d entries; want %d", st.Applied, want)
	}
	s.Kill()
	return st
}

// buildCheckpointed runs a server on dir with periodic checkpoints every
// `every` entries and writes entries 1..n through it, so dir ends up holding
// whatever those checkpoints left: the latest snapshot plus the WAL entries
// after it. The server is a coordinator with no backups, so each entry
// commits and is applied as soon as it is appended.
//
// fsync is off while building: recovery only reads the files, and 100k
// fsyncs would take minutes under WSL2.
func buildCheckpointed(b *testing.B, dir string, n, every uint64) {
	b.Helper()
	s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir, NoSync: true, CheckpointEvery: every})
	if err != nil {
		b.Fatal(err)
	}
	s.mu.Lock()
	s.view = common.View{Num: 1, Primary: "s1"}
	s.role, s.ready = rolePrimary, true
	for i := uint64(1); i <= n; i++ {
		s.appendLocked(benchEntry(i))
	}
	s.mu.Unlock()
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

// Benchmark: recovery time vs log length with periodic checkpoints on.
//
// Unlike the snapshot+wal case above, which builds a snapshot by hand, the
// data directory here is whatever a server running with CheckpointEvery left
// behind, so this measures the checkpoints themselves. Recovery loads the
// latest snapshot and replays the fewer than CheckpointEvery entries after
// it, so its time should stay roughly flat as the log grows. What still grows
// is the snapshot: the workload's list gains an item every tenth entry.
//
// Each log length is measured at both ends of a checkpoint interval:
//
//   - best: the crash comes right after a checkpoint (n entries, a multiple
//     of every), so nothing is replayed from the WAL;
//   - worst: the crash comes just before the next one (n-1 entries), so
//     every-1 entries are replayed.
//
// Run with:
//
//	go test ./server -run '^$' -bench RecoveryWithCheckpoints -benchtime 20x
func BenchmarkRecoveryWithCheckpoints(b *testing.B) {
	cases := []struct {
		name string
		less uint64 // entries short of n
	}{{"best", 0}, {"worst", 1}}
	for _, every := range []uint64{1_000, 10_000} {
		for _, n := range []uint64{10_000, 100_000} {
			for _, tc := range cases {
				n := n - tc.less
				b.Run(fmt.Sprintf("every=%d/%s/entries=%d", every, tc.name, n), func(b *testing.B) {
					benchRecoveryWithCheckpoints(b, n, every)
				})
			}
		}
	}
}

// benchRecoveryWithCheckpoints builds n entries with checkpoints every
// `every` entries, then times restarts. It also reports how many WAL
// entries each restart replayed and the snapshot file's size.
func benchRecoveryWithCheckpoints(b *testing.B, n, every uint64) {
	dir := b.TempDir()
	buildCheckpointed(b, dir, n, every)
	snapSize := fileSize(b, filepath.Join(dir, snapshotFile))

	b.ResetTimer()
	start := time.Now()
	var st Status
	for i := 0; i < b.N; i++ {
		st = recoverOnce(b, dir, n)
	}
	elapsed := time.Since(start)
	b.StopTimer()

	b.ReportMetric(float64(elapsed.Microseconds())/1000/float64(b.N), "ms/recovery")
	b.ReportMetric(float64(st.LastIndex+1-st.LogStart), "replayed-entries")
	b.ReportMetric(float64(snapSize)/1024, "snapshot-KB")
}

// Benchmark: the cost of one checkpoint vs the size of the applied state.
//
// A checkpoint encodes every key and the duplicate table, writes the snapshot
// file, and rewrites the WAL, while holding the server's lock. Writes wait
// behind it, so its cost divided by CheckpointEvery is the average overhead
// it adds to each write. Measured with fsync on (the real configuration:
// two file fsyncs and two directory fsyncs) and off.
//
// Run with:
//
//	go test ./server -run '^$' -bench 'Checkpoint$' -benchtime 20x
func BenchmarkCheckpoint(b *testing.B) {
	for _, fsync := range []bool{true, false} {
		for _, keys := range []uint64{1_000, 10_000, 100_000} {
			b.Run(fmt.Sprintf("fsync=%v/keys=%d", fsync, keys), func(b *testing.B) {
				// One Put per key, 64-byte values, from 16 clients.
				dir := b.TempDir()
				s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir, NoSync: true})
				if err != nil {
					b.Fatal(err)
				}
				defer s.Kill()
				s.mu.Lock()
				defer s.mu.Unlock()
				s.view = common.View{Num: 1, Primary: "s1"}
				s.role, s.ready = rolePrimary, true
				for i := uint64(1); i <= keys; i++ {
					e := benchEntry(i)
					e.Kind, e.NS, e.Key, e.Version = common.OpSet, "notes", fmt.Sprintf("k%d", i), 1
					s.appendLocked(e)
				}
				s.syncWrites = fsync
				s.checkpointLocked() // untimed: the first one also clears the log

				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					s.checkpointLocked()
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Microseconds())/1000/float64(b.N), "ms/checkpoint")
				b.ReportMetric(float64(fileSize(b, filepath.Join(dir, snapshotFile)))/1024, "snapshot-KB")
			})
		}
	}
}

// fileSize returns the size of path, or 0 if it does not exist (no
// checkpoint was taken yet).
func fileSize(b *testing.B, path string) int64 {
	b.Helper()
	fi, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		b.Fatal(err)
	}
	return fi.Size()
}
