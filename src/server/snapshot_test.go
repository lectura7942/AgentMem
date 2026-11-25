package server

import (
	"reflect"
	"testing"

	"agentmem/common"
)

func testSnapshot() common.Snapshot {
	return common.Snapshot{
		Index: 7,
		KVs: []common.SnapshotKV{
			{NS: "findings", Key: "f", IsList: true, Items: [][]byte{[]byte("a"), []byte("b")}, Version: 2},
			{NS: "notes", Key: "budget", Value: []byte("1500"), Version: 3},
		},
		Dups: []common.SnapshotDup{{ClientID: "w1", Seq: 4, Index: 6, Version: 2}},
	}
}

func TestSnapshotFileRoundTrip(t *testing.T) {
	dir := t.TempDir()
	if snap, err := readSnapshotFile(dir); err != nil || snap != nil {
		t.Fatalf("empty dir: %+v, %v; want nil, nil", snap, err)
	}
	want := testSnapshot()
	if err := writeSnapshotFile(dir, want); err != nil {
		t.Fatal(err)
	}
	got, err := readSnapshotFile(dir)
	if err != nil || !reflect.DeepEqual(*got, want) {
		t.Fatalf("read back %+v, %v; want %+v", got, err, want)
	}
}

// Restoring a snapshot and taking one again gives the same snapshot, and the
// log keeps log[i].Index == i with placeholders below logStart.
func TestRestoreThenSnapshot(t *testing.T) {
	s := newServer("s1", "vm", nil, common.DefaultTiming())
	want := testSnapshot()
	s.restoreSnapshotLocked(want)
	if got := s.snapshotLocked(); !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot after restore = %+v; want %+v", got, want)
	}
	if s.logStart != 8 || s.lastIndex() != 7 || s.applied != 7 || s.commitIndex != 7 {
		t.Fatalf("logStart %d last %d applied %d commit %d; want 8, 7, 7, 7", s.logStart, s.lastIndex(), s.applied, s.commitIndex)
	}
	for i, e := range s.log {
		if e.Index != uint64(i) {
			t.Fatalf("log[%d].Index = %d", i, e.Index)
		}
	}
	if got := s.AppliedEntries(); len(got) != 0 {
		t.Fatalf("AppliedEntries returned placeholders: %+v", got)
	}
}

// A WAL continuing a snapshot at index 3 skips entries the snapshot covers.
// This is also what a crash between writing the snapshot and emptying the
// WAL leaves behind: the old records are skipped, the newer ones kept.
func TestWALReplayFromSnapshotBase(t *testing.T) {
	dir := t.TempDir()
	writeWAL(t, dir, func(w *wal) {
		for i := uint64(1); i <= 5; i++ {
			w.addEntry(entry(i, "v"))
		}
		w.addCommit(2)
	})
	_, rec, err := openWALFrom(dir, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.entries) != 2 || rec.entries[0].Index != 4 || rec.entries[1].Index != 5 {
		t.Fatalf("entries = %+v; want indexes 4, 5", rec.entries)
	}
	if rec.commit != 3 {
		t.Fatalf("commit = %d; want 3 (the snapshot index; the commit record 2 is older)", rec.commit)
	}

	// A truncate below the base drops everything after the snapshot.
	dir2 := t.TempDir()
	writeWAL(t, dir2, func(w *wal) {
		for i := uint64(1); i <= 5; i++ {
			w.addEntry(entry(i, "v"))
		}
		w.addTruncate(1)
	})
	if _, rec, err := openWALFrom(dir2, 3); err != nil || len(rec.entries) != 0 || rec.commit != 3 {
		t.Fatalf("entries %+v commit %d err %v; want none, 3", rec.entries, rec.commit, err)
	}
}

// A server restarted on a directory with a snapshot and a WAL recovers both.
func TestServerRecoversFromSnapshotAndWAL(t *testing.T) {
	dir := t.TempDir()
	snap := testSnapshot()
	if err := writeSnapshotFile(dir, snap); err != nil {
		t.Fatal(err)
	}
	writeWAL(t, dir, func(w *wal) {
		e := entry(8, "1200")
		e.NS, e.Key, e.Version = "notes", "budget", 4
		w.addEntry(e)
		w.addCommit(8)
	})
	s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Kill()
	st := s.Status()
	if st.LogStart != 8 || st.LastIndex != 8 || st.Applied != 8 {
		t.Fatalf("status %+v; want log start 8, last 8, applied 8", st)
	}
	if rec := s.kv[keyID{"notes", "budget"}]; string(rec.value) != "1200" || rec.version != 4 {
		t.Fatalf("budget = %q v%d; want 1200 v4", rec.value, rec.version)
	}
	if rec := s.kv[keyID{"findings", "f"}]; !rec.isList || len(rec.items) != 2 {
		t.Fatalf("list from snapshot lost: %+v", rec)
	}
	if d := s.dups["w1"]; d.seq != 4 {
		t.Fatalf("duplicate table from snapshot lost: %+v", s.dups)
	}
}

// The hash depends only on the state, not on how it was built, and changes
// when any key, list item or duplicate-table row changes.
func TestStateHash(t *testing.T) {
	base := testSnapshot()
	a := newServer("a", "vm", nil, common.DefaultTiming())
	a.restoreSnapshotLocked(base)
	b := newServer("b", "vm", nil, common.DefaultTiming())
	b.restoreSnapshotLocked(base)
	ia, ha := a.StateHash()
	ib, hb := b.StateHash()
	if ia != ib || ha != hb {
		t.Fatalf("equal states hash differently: %d %x vs %d %x", ia, ha, ib, hb)
	}

	changes := map[string]func(*common.Snapshot){
		"value":     func(s *common.Snapshot) { s.KVs[1].Value = []byte("1400") },
		"version":   func(s *common.Snapshot) { s.KVs[1].Version++ },
		"list item": func(s *common.Snapshot) { s.KVs[0].Items[1] = []byte("c") },
		"dup seq":   func(s *common.Snapshot) { s.Dups[0].Seq++ },
		"key gone":  func(s *common.Snapshot) { s.KVs = s.KVs[:1] },
	}
	for name, change := range changes {
		snap := testSnapshot()
		change(&snap)
		if hashSnapshot(snap) == ha {
			t.Errorf("changing the %s did not change the hash", name)
		}
	}
}
