package server

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"agentmem/common"
)

func entry(i uint64, val string) common.Entry {
	return common.Entry{
		Index: i, View: 1, Kind: common.OpSet, NS: "ns", Key: "k",
		Value: []byte(val), Version: i, ClientID: "c", Seq: i,
	}
}

func writeWAL(t *testing.T, dir string, build func(w *wal)) {
	t.Helper()
	w, _, err := openWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	build(w)
	if err := w.flush(true); err != nil {
		t.Fatal(err)
	}
	w.close()
}

func TestWALReplaysEntriesTruncatesAndCommits(t *testing.T) {
	dir := t.TempDir()
	writeWAL(t, dir, func(w *wal) {
		for i := uint64(1); i <= 4; i++ {
			w.addEntry(entry(i, "old"))
		}
		w.addCommit(2)
		w.addTruncate(2) // drop uncommitted 3, 4
		w.addEntry(entry(3, "new"))
		w.addCommit(3)
	})

	_, rec, err := openWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := []common.Entry{entry(1, "old"), entry(2, "old"), entry(3, "new")}
	if !reflect.DeepEqual(rec.entries, want) {
		t.Fatalf("entries = %+v; want %+v", rec.entries, want)
	}
	if rec.commit != 3 {
		t.Fatalf("commit = %d; want 3", rec.commit)
	}
}

// A crash in the middle of a write leaves a partial record at the end. Replay
// must keep every complete record, drop the partial one, and let new records
// follow the last good one.
func TestWALCutsTornTail(t *testing.T) {
	dir := t.TempDir()
	writeWAL(t, dir, func(w *wal) {
		w.addEntry(entry(1, "a"))
		w.addEntry(entry(2, "b"))
	})
	path := filepath.Join(dir, walFile)
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Append the first half of a third record, as if the crash hit mid-write.
	var torn wal
	torn.addEntry(entry(3, "c"))
	if err := os.WriteFile(path, append(full, torn.buf[:len(torn.buf)/2]...), 0o644); err != nil {
		t.Fatal(err)
	}

	writeWAL(t, dir, func(w *wal) { w.addEntry(entry(3, "after")) })

	_, rec, err := openWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := []common.Entry{entry(1, "a"), entry(2, "b"), entry(3, "after")}
	if !reflect.DeepEqual(rec.entries, want) {
		t.Fatalf("entries = %+v; want %+v", rec.entries, want)
	}
}

func TestWALCommitNeverPastLog(t *testing.T) {
	dir := t.TempDir()
	writeWAL(t, dir, func(w *wal) {
		w.addEntry(entry(1, "a"))
		w.addCommit(5)
	})
	_, rec, err := openWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rec.commit != 1 {
		t.Fatalf("commit = %d; want 1 (clamped to the log)", rec.commit)
	}
}

// A server restarted on the same directory comes back with the same log and
// applied state, and a killed server never writes to the file again.
func TestServerRecoversFromWAL(t *testing.T) {
	dir := t.TempDir()
	s, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.role, s.ready = rolePrimary, true // no backups: each entry commits at once
	for i := uint64(1); i <= 3; i++ {
		s.appendLocked(common.Entry{Kind: common.OpSet, NS: "ns", Key: "k", Value: []byte{byte(i)}, Version: i, ClientID: "c", Seq: i})
	}
	s.appendLocked(common.Entry{Kind: common.OpAppend, NS: "ns", Key: "list", Value: []byte("x"), Version: 1, ClientID: "c", Seq: 4})
	s.mu.Unlock()
	before := s.AppliedEntries()
	s.Kill()
	s.mu.Lock()
	s.appendLocked(common.Entry{Kind: common.OpSet, NS: "ns", Key: "late", Version: 1}) // after the crash
	s.mu.Unlock()

	r, err := NewWithOptions("s1", "vm", nil, common.DefaultTiming(), Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Kill()
	if got := r.AppliedEntries(); !reflect.DeepEqual(got, before) {
		t.Fatalf("recovered applied entries = %+v; want %+v", got, before)
	}
	if st := r.Status(); st.LastIndex != 4 || st.Role != "idle" {
		t.Fatalf("recovered status %+v; want LastIndex 4 and idle", st)
	}
	if rec := r.kv[keyID{"ns", "k"}]; rec.version != 3 || string(rec.value) != "\x03" {
		t.Fatalf("recovered ns/k = %+v; want version 3", rec)
	}
	if rec := r.kv[keyID{"ns", "list"}]; !rec.isList || len(rec.items) != 1 {
		t.Fatalf("recovered ns/list = %+v; want a list of one item", rec)
	}
	if d := r.dups["c"]; d.seq != 4 {
		t.Fatalf("recovered duplicate table entry for c = %+v; want seq 4", d)
	}
}
