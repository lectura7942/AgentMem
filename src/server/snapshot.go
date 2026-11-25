package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"agentmem/common"
)

// State transfer by snapshot.
//
// A joining server that is far behind (more than SnapshotLag entries, or
// behind the start of the coordinator's own log) is sent a snapshot of the
// coordinator's applied state instead of the whole log. Replication then
// continues from the snapshot's index.
//
// The in-memory log keeps the rule log[i].Index == i: positions up to the
// snapshot index hold empty placeholder entries, and logStart is the first
// real one. A server never sends placeholders: entries below logStart are
// only ever sent as a snapshot.
//
// On disk, the snapshot is written to its own file (atomically: temp file,
// fsync, rename, fsync dir) and the WAL is then emptied; it continues from
// the snapshot's index. A crash between the two leaves the snapshot and the
// old WAL, whose entries at or below the snapshot index are skipped on replay.

// SnapshotLag: a joining server further behind than this gets a snapshot.
const SnapshotLag = 2 * maxBatch

const snapshotFile = "snapshot"

// snapshotLocked returns the applied state.
func (s *Server) snapshotLocked() common.Snapshot {
	snap := common.Snapshot{Index: s.applied}
	for k, rec := range s.kv {
		kv := common.SnapshotKV{NS: k.ns, Key: k.key, Version: rec.version, IsList: rec.isList}
		if rec.isList {
			kv.Items = append([][]byte(nil), rec.items...)
		} else {
			kv.Value = append([]byte(nil), rec.value...)
		}
		snap.KVs = append(snap.KVs, kv)
	}
	sort.Slice(snap.KVs, func(i, j int) bool {
		a, b := snap.KVs[i], snap.KVs[j]
		return a.NS < b.NS || (a.NS == b.NS && a.Key < b.Key)
	})
	for c, d := range s.dups {
		snap.Dups = append(snap.Dups, common.SnapshotDup{ClientID: c, Seq: d.seq, Index: d.index, Version: d.version})
	}
	sort.Slice(snap.Dups, func(i, j int) bool { return snap.Dups[i].ClientID < snap.Dups[j].ClientID })
	return snap
}

// restoreSnapshotLocked replaces the log and applied state with snap. The
// log becomes placeholders up to snap.Index; real entries follow from there.
func (s *Server) restoreSnapshotLocked(snap common.Snapshot) {
	s.log = make([]common.Entry, snap.Index+1)
	for i := range s.log {
		s.log[i].Index = uint64(i)
	}
	s.logStart = snap.Index + 1
	s.kv = make(map[keyID]record, len(snap.KVs))
	for _, kv := range snap.KVs {
		rec := record{version: kv.Version, isList: kv.IsList}
		if kv.IsList {
			rec.items = append([][]byte(nil), kv.Items...)
		} else {
			rec.value = append([]byte(nil), kv.Value...)
		}
		s.kv[keyID{kv.NS, kv.Key}] = rec
	}
	s.dups = make(map[string]dupRecord, len(snap.Dups))
	for _, d := range snap.Dups {
		s.dups[d.ClientID] = dupRecord{seq: d.Seq, index: d.Index, version: d.Version}
	}
	s.applied = snap.Index
	s.commitIndex = snap.Index
}

// InstallSnapshot is the receiving side of snapshot transfer.
func (s *Server) InstallSnapshot(args *common.InstallSnapshotArgs, reply *common.InstallSnapshotReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead.Load() {
		return errDead
	}
	if args.View < s.view.Num {
		reply.Err, reply.View = common.ErrStaleView, s.view.Num
		return nil
	}
	if args.View > s.view.Num {
		s.adoptViewLocked(args.View, args.Primary)
	}
	reply.View = s.view.Num
	if (s.role != roleBackup && s.role != roleJoining) || s.view.Primary != args.Primary {
		reply.Err = common.ErrWrongServer
		return nil
	}
	s.trimLocked()

	snap := args.Snapshot
	// Install only if it is ahead of everything we hold. After trimming, our
	// log is committed entries plus entries from this coordinator, so if it
	// already reaches snap.Index it matches the coordinator up to there.
	// This also makes a delayed duplicate harmless: it can never replace
	// entries a coordinator has already counted.
	if snap.Index > s.lastIndex() {
		if s.wal != nil {
			if err := writeSnapshotFileSync(s.walDir, snap, s.syncWrites); err != nil {
				panic(fmt.Sprintf("server %s: snapshot write: %v", s.name, err))
			}
			if err := s.wal.reset(); err != nil {
				panic(fmt.Sprintf("server %s: wal reset: %v", s.name, err))
			}
		}
		s.restoreSnapshotLocked(snap)
		s.walCommit = snap.Index
	}
	reply.Err, reply.MatchIndex, reply.LastIndex = common.OK, snap.Index, s.lastIndex()
	return nil
}

// sendSnapshot sends the coordinator's snapshot to b for view vnum and
// records the result like a successful Replicate. Called without s.mu.
func (s *Server) sendSnapshot(vnum uint64, b string, snap common.Snapshot) error {
	args := common.InstallSnapshotArgs{View: vnum, Primary: s.name, Snapshot: snap}
	var reply common.InstallSnapshotReply
	if err := s.ep.Call(b, "InstallSnapshot", &args, &reply); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead.Load() || s.role != rolePrimary || s.view.Num != vnum {
		return nil
	}
	switch reply.Err {
	case common.OK:
		s.recordMatchLocked(b, reply.MatchIndex)
	case common.ErrStaleView:
		if reply.View > s.view.Num {
			s.setRoleLocked(roleIdle)
		}
	}
	return nil
}

// ---- On disk ----

// writeSnapshotFile atomically replaces dir's snapshot with snap, fsyncing.
func writeSnapshotFile(dir string, snap common.Snapshot) error {
	return writeSnapshotFileSync(dir, snap, true)
}

// writeSnapshotFileSync is writeSnapshotFile that fsyncs only if sync is set,
// so servers run with Options.NoSync skip it here as they do for the WAL.
func writeSnapshotFileSync(dir string, snap common.Snapshot, sync bool) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		return err
	}
	tmp := filepath.Join(dir, snapshotFile+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return err
	}
	if sync {
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, snapshotFile)); err != nil {
		return err
	}
	if !sync {
		return nil
	}
	d, err := os.Open(dir) // make the rename itself durable
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// readSnapshotFile returns dir's snapshot, or nil if there is none.
func readSnapshotFile(dir string) (*common.Snapshot, error) {
	data, err := os.ReadFile(filepath.Join(dir, snapshotFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var snap common.Snapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snap); err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	return &snap, nil
}

// reset empties the WAL; it continues from the snapshot just written.
func (w *wal) reset() error {
	w.buf = w.buf[:0]
	if err := w.f.Truncate(0); err != nil {
		return err
	}
	if _, err := w.f.Seek(0, 0); err != nil {
		return err
	}
	return w.f.Sync()
}

// StateHash returns the applied index and a hash of the applied state at
// that index: every key (plain values and lists) and the duplicate table.
// Two servers that applied the same log up to the same index have the same
// hash, however they got there (live replication, WAL replay, snapshot).
// Used to check property 10 (recovery correctness).
func (s *Server) StateHash() (uint64, [32]byte) {
	s.mu.Lock()
	snap := s.snapshotLocked()
	s.mu.Unlock()
	return snap.Index, hashSnapshot(snap)
}

func hashSnapshot(snap common.Snapshot) [32]byte {
	h := sha256.New()
	var buf []byte
	num := func(v uint64) { buf = binary.AppendUvarint(buf[:0], v); h.Write(buf) }
	str := func(b []byte) { num(uint64(len(b))); h.Write(b) }
	// Index is not hashed: the caller compares it separately.
	num(uint64(len(snap.KVs)))
	for _, kv := range snap.KVs {
		str([]byte(kv.NS))
		str([]byte(kv.Key))
		num(kv.Version)
		if kv.IsList {
			num(1)
			num(uint64(len(kv.Items)))
			for _, it := range kv.Items {
				str(it)
			}
		} else {
			num(0)
			str(kv.Value)
		}
	}
	num(uint64(len(snap.Dups)))
	for _, d := range snap.Dups {
		str([]byte(d.ClientID))
		num(d.Seq)
		num(d.Index)
		num(d.Version)
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}
