package server

import (
	"fmt"
	"reflect"
	"testing"

	"agentmem/common"
)

// newPrimary returns a server on dir acting as a ready coordinator of view 1
// with the given backups. With no backups every appended entry commits and
// is applied at once; with backups, entries commit only as far as match.
func newPrimary(t *testing.T, dir string, every uint64, backups ...string) *Server {
	t.Helper()
	s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir, CheckpointEvery: every})
	if err != nil {
		t.Fatal(err)
	}
	s.view = common.View{Num: 1, Primary: "s1", Backups: backups}
	s.role, s.ready = rolePrimary, true
	return s
}

// write appends writes from..to: Puts to ns/k<i%3>, and an Append to ns/list
// every fourth one, from client c<i%5> with Seq i. With five clients, some
// clients' latest writes end up only in a checkpoint.
func write(s *Server, from, to uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := from; i <= to; i++ {
		e := common.Entry{Kind: common.OpSet, NS: "ns", Key: fmt.Sprintf("k%d", i%3), Value: []byte(fmt.Sprint(i)), ClientID: fmt.Sprintf("c%d", i%5), Seq: i}
		if i%4 == 0 {
			e.Kind, e.Key = common.OpAppend, "list"
		}
		e.Version = s.tentVer[keyID{e.NS, e.Key}] + 1
		s.appendLocked(e)
	}
}

// appliedState is a server's applied state, copied straight from its maps
// rather than through snapshotLocked, so a bug in snapshots can't hide by
// appearing on both sides of a comparison.
type appliedState struct {
	kv   map[keyID]record
	dups map[string]dupRecord
}

func state(s *Server) (appliedState, Status) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := appliedState{kv: make(map[keyID]record), dups: make(map[string]dupRecord)}
	for k, rec := range s.kv {
		rec.items = append([][]byte(nil), rec.items...)
		st.kv[k] = rec
	}
	for c, d := range s.dups {
		st.dups[c] = d
	}
	status := Status{LastIndex: s.lastIndex(), CommitIndex: s.commitIndex, Applied: s.applied, LogStart: s.logStart}
	return st, status
}

// A checkpointing server drops the entries a checkpoint covers, from memory
// and from the WAL, and a restart from snapshot + WAL restores exactly the
// state it had: every key, every list, and the duplicate table.
func TestCheckpointRecovery(t *testing.T) {
	dir := t.TempDir()
	s := newPrimary(t, dir, 5)
	write(s, 1, 23)
	want, wantSt := state(s)
	if wantSt.LogStart != 21 {
		t.Fatalf("log start = %d after 23 entries, checkpointing every 5; want 21", wantSt.LogStart)
	}
	if n := len(s.AppliedEntries()); n != 3 {
		t.Fatalf("log holds %d applied entries after the checkpoint; want 3", n)
	}
	s.Kill()

	// The WAL holds only the entries after the checkpoint.
	_, rec, err := openWALFrom(dir, 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.entries) != 3 || rec.entries[0].Index != 21 {
		t.Fatalf("WAL after checkpoint holds %+v; want entries 21..23", rec.entries)
	}

	r := newPrimary(t, dir, 5)
	got, gotSt := state(r)
	if gotSt != wantSt {
		t.Fatalf("recovered status %+v; want %+v", gotSt, wantSt)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("recovered state differs:\n got %+v\nwant %+v", got, want)
	}
	// c4's latest write (19) is only in the snapshot, not in the WAL.
	if d := r.dups["c4"]; d.seq != 19 {
		t.Fatalf("recovered duplicate table entry for c4 = %+v; want seq 19 (from the snapshot)", d)
	}

	// The recovered server keeps going: new entries follow the old ones,
	// further checkpoints happen, and everything survives another restart.
	write(r, 24, 37)
	want, wantSt = state(r)
	if wantSt.LogStart != 36 {
		t.Fatalf("log start = %d after 37 entries; want 36", wantSt.LogStart)
	}
	r.Kill()
	r2 := newPrimary(t, dir, 5)
	defer r2.Kill()
	if got, gotSt := state(r2); gotSt != wantSt || !reflect.DeepEqual(got, want) {
		t.Fatalf("second recovery: %+v %+v; want %+v %+v", gotSt, got, wantSt, want)
	}
}

// A checkpoint covers only applied entries. Entries after them, which may be
// uncommitted entries this server already reported as stored, must stay in
// the log and the WAL and survive a restart.
func TestCheckpointKeepsUncommittedEntries(t *testing.T) {
	dir := t.TempDir()
	s := newPrimary(t, dir, 5, "b") // with a backup, entries wait for it to commit
	write(s, 1, 10)
	s.mu.Lock()
	if s.commitIndex != 0 {
		t.Fatalf("setup: commit index %d before the backup has anything; want 0", s.commitIndex)
	}
	s.match["b"] = 6 // the backup has 1..6, so they commit and are applied
	s.advanceCommitLocked()
	tail := append([]common.Entry(nil), s.log[7:]...)
	s.mu.Unlock()
	_, st := state(s)
	if st.Applied != 6 || st.LogStart != 7 || st.LastIndex != 10 {
		t.Fatalf("after commit to 6: %+v; want applied 6, log start 7 (checkpointed), last index 10", st)
	}
	s.Kill()

	r := newPrimary(t, dir, 5, "b")
	defer r.Kill()
	_, rst := state(r)
	if rst != st {
		t.Fatalf("recovered status %+v; want %+v", rst, st)
	}
	r.mu.Lock()
	got := append([]common.Entry(nil), r.log[7:]...)
	r.mu.Unlock()
	if !reflect.DeepEqual(got, tail) {
		t.Fatalf("recovered uncommitted entries %+v; want %+v", got, tail)
	}
}

// Without CheckpointEvery the log and the WAL keep every entry.
func TestNoCheckpointByDefault(t *testing.T) {
	dir := t.TempDir()
	s := newPrimary(t, dir, 0)
	write(s, 1, 30)
	defer s.Kill()
	if _, st := state(s); st.LogStart != 1 {
		t.Fatalf("log start = %d without checkpoints; want 1", st.LogStart)
	}
	if n := len(s.AppliedEntries()); n != 30 {
		t.Fatalf("log holds %d applied entries; want 30", n)
	}
}
