package server

import (
	"fmt"

	"agentmem/common"
)

// Periodic checkpoints (log truncation).
//
// Without checkpoints a server's log and WAL grow forever, and a restart
// replays every entry. Once CheckpointEvery entries were applied since the
// last checkpoint, a server:
//
//  1. writes its applied state as a snapshot (snapshot.go, the same file and
//     format that state transfer installs);
//  2. rewrites its WAL to hold only the entries after the snapshot, which
//     may include uncommitted entries it already told the coordinator it
//     stores, so the WAL is rewritten rather than emptied;
//  3. replaces the entries the snapshot covers with placeholders and moves
//     logStart past them, like an installed snapshot.
//
// A crash between steps 1 and 2 leaves the new snapshot next to the old WAL;
// replay skips the WAL entries the snapshot covers (openWALFrom).
//
// Why dropping entries up to applied is safe: applied <= commitIndex, and
// every backup and caught-up joining server holds every committed entry, so
// none of them ever needs an entry below logStart. A joining server that is
// not caught up may; the replicator sends it a snapshot instead (replicate.go).
//
// Placeholders free each entry's data but keep its slot, so memory still
// grows by one empty entry per write; the WAL and recovery time do not.

// maybeCheckpointLocked takes a checkpoint if enough entries were applied
// since the last one. Called after applying committed entries.
func (s *Server) maybeCheckpointLocked() {
	if s.wal == nil || s.checkpointEvery == 0 {
		return
	}
	// Entries logStart..applied are applied but not yet in a snapshot.
	if s.applied+1-s.logStart < s.checkpointEvery {
		return
	}
	s.checkpointLocked()
}

// checkpointLocked writes a checkpoint at the applied index and drops the
// log entries it covers. A disk error is outside our failure model, so it
// stops the process.
func (s *Server) checkpointLocked() {
	snap := s.snapshotLocked() // the applied state, at index s.applied
	if err := writeSnapshotFileSync(s.walDir, snap, s.syncWrites); err != nil {
		panic(fmt.Sprintf("server %s: checkpoint: %v", s.name, err))
	}

	// The snapshot is durable, so the WAL needs only what comes after it.
	rest := append([]common.Entry(nil), s.log[snap.Index+1:]...)
	if err := s.wal.rewrite(s.walDir, rest, s.commitIndex, s.syncWrites); err != nil {
		panic(fmt.Sprintf("server %s: wal rewrite: %v", s.name, err))
	}
	s.walCommit = s.commitIndex

	for i := s.logStart; i <= snap.Index; i++ {
		s.log[i] = common.Entry{Index: i}
	}
	s.logStart = snap.Index + 1
}
