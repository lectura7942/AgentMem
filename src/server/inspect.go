package server

import (
	"os"
	"path/filepath"

	"agentmem/common"
)

// Inspection is a read-only view of one server, for the demo page.
type Inspection struct {
	// KVs is the committed key-value state held in memory.
	KVs []common.SnapshotKV
	// Snapshot is the snapshot file on disk (the last checkpoint or
	// installed snapshot), nil if there is none.
	Snapshot *common.Snapshot
	// WAL holds the entries recorded in the WAL file on disk, after the
	// snapshot at WALBase (0 when there is none). WALCommit is the highest
	// commit record in the file. Read from the file, not from memory, so a
	// killed server shows exactly what a restart would recover.
	WALBase   uint64
	WAL       []common.Entry
	WALCommit uint64
}

// Inspect returns the server's committed state and the contents of its WAL
// file. It only reads; it never changes the server or its files.
func (s *Server) Inspect() (Inspection, error) {
	s.mu.Lock() // WAL writes happen under s.mu, so no record is half-written
	defer s.mu.Unlock()
	in := Inspection{KVs: s.snapshotLocked().KVs}
	if s.walDir == "" {
		return in, nil
	}
	snap, err := readSnapshotFile(s.walDir)
	if err != nil {
		return in, err
	}
	if snap != nil {
		in.Snapshot, in.WALBase = snap, snap.Index
	}
	f, err := os.Open(filepath.Join(s.walDir, walFile))
	if err != nil {
		return in, err
	}
	defer f.Close()
	rec, _, err := replayWALFrom(f, in.WALBase)
	if err != nil {
		return in, err
	}
	in.WAL, in.WALCommit = rec.entries, rec.commit
	return in, nil
}
