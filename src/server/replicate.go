package server

import (
	"fmt"
	"time"

	"agentmem/common"
)

const maxBatch = 256

// startReplicatorsLocked starts one replicator per backup and joining server
// of the current view. Replicators from older views exit on their own when
// they see the view number change.
func (s *Server) startReplicatorsLocked() {
	members := make(map[string]bool)
	s.wake = make(map[string]chan struct{})
	targets := append(append([]string(nil), s.view.Backups...), s.view.Joining...)
	for _, b := range targets {
		members[b] = true
		if _, ok := s.next[b]; !ok {
			if s.view.IsJoining(b) {
				// Start optimistically at our log's end: a joiner holding
				// less answers ErrLogMismatch with its last index, which
				// tells us whether to send entries or a snapshot.
				s.next[b] = s.lastIndex() + 1
			} else {
				s.next[b] = s.match[b] + 1
			}
		}
		ch := make(chan struct{}, 1)
		s.wake[b] = ch
		go s.replicator(s.view.Num, b, ch)
	}
	for b := range s.match {
		if !members[b] {
			delete(s.match, b)
		}
	}
	for b := range s.next {
		if !members[b] {
			delete(s.next, b)
		}
	}
	for b := range s.confirmed {
		if !members[b] {
			delete(s.confirmed, b)
		}
	}
	// Only still-joining servers need tracking; the view manager has made the
	// others backups (or dropped them).
	for j := range s.caughtUp {
		if !s.view.IsJoining(j) {
			delete(s.caughtUp, j)
		}
	}
}

// replicator streams the coordinator's log to backup b for view vnum. When
// the backup is up to date it still sends an empty Replicate every
// ReplicateInterval, which carries the commit index and renews the read lease.
func (s *Server) replicator(vnum uint64, b string, wake chan struct{}) {
	for {
		s.mu.Lock()
		if s.dead.Load() || s.role != rolePrimary || !s.ready || s.view.Num != vnum {
			s.mu.Unlock()
			return
		}
		last := s.lastIndex()
		next := s.next[b]
		if next < 1 {
			next = 1
		}
		if next > last+1 {
			next = last + 1
		}
		// Entries before logStart exist only as a snapshot; a joining
		// server far behind also gets one rather than the whole log.
		if next < s.logStart || (s.view.IsJoining(b) && !s.caughtUp[b] && last+1-next > SnapshotLag) {
			snap := s.snapshotLocked()
			s.mu.Unlock()
			if err := s.sendSnapshot(vnum, b, snap); err != nil {
				time.Sleep(s.t.ReplicateInterval)
			}
			continue
		}
		end := last + 1
		if end > next+maxBatch {
			end = next + maxBatch
		}
		args := common.ReplicateArgs{
			View:        vnum,
			Primary:     s.name,
			PrevIndex:   next - 1,
			Entries:     append([]common.Entry(nil), s.log[next:end]...),
			CommitIndex: s.commitIndex,
		}
		s.mu.Unlock()

		sent := time.Now()
		var reply common.ReplicateReply
		err := s.ep.Call(b, "Replicate", &args, &reply)

		more := false
		s.mu.Lock()
		if s.dead.Load() || s.role != rolePrimary || s.view.Num != vnum {
			s.mu.Unlock()
			return
		}
		if err == nil {
			switch reply.Err {
			case common.OK:
				if sent.After(s.confirmed[b]) {
					s.confirmed[b] = sent
				}
				s.recordMatchLocked(b, reply.MatchIndex)
				more = s.next[b] <= s.lastIndex()
			case common.ErrLogMismatch:
				s.next[b] = reply.LastIndex + 1
				more = true
			case common.ErrStaleView:
				// A newer view exists, so we are fenced. Stop serving now;
				// the next ping tells us our new role.
				if reply.View > s.view.Num {
					s.setRoleLocked(roleIdle)
				}
				s.mu.Unlock()
				return
			}
		}
		s.mu.Unlock()

		if err != nil {
			time.Sleep(s.t.ReplicateInterval)
			continue
		}
		if !more {
			select {
			case <-wake:
			case <-time.After(s.t.ReplicateInterval):
			}
		}
	}
}

// recordMatchLocked notes that b holds our log up to m (from a Replicate or
// InstallSnapshot reply) and commits what that allows.
func (s *Server) recordMatchLocked(b string, m uint64) {
	if m > s.match[b] {
		s.match[b] = m
	}
	if s.next[b] < s.match[b]+1 {
		s.next[b] = s.match[b] + 1
	}
	// A joining server that now holds every committed entry is caught up.
	// Commits from here on wait for it (see advanceCommitLocked), so it
	// keeps holding every committed entry and is safe to make a backup.
	if s.view.IsJoining(b) && !s.caughtUp[b] && s.match[b] >= s.commitIndex {
		s.caughtUp[b] = true
	}
	s.advanceCommitLocked()
}

// Replicate is the backup side of replication.
func (s *Server) Replicate(args *common.ReplicateArgs, reply *common.ReplicateReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead.Load() {
		return errDead // killed while we waited for the lock; the WAL is closed
	}

	if args.View < s.view.Num {
		reply.Err, reply.View = common.ErrStaleView, s.view.Num // fencing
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
	// Back in the view after being out of it: drop stale uncommitted entries
	// before acknowledging anything (see trimLocked).
	s.trimLocked()

	last := s.lastIndex()
	if args.PrevIndex > last {
		reply.Err, reply.LastIndex = common.ErrLogMismatch, last
		return nil
	}
	var added []common.Entry
	truncated, truncatedTo := false, uint64(0)
	for i, e := range args.Entries {
		idx := args.PrevIndex + 1 + uint64(i)
		if idx < s.logStart {
			continue // covered by our snapshot (a delayed message)
		}
		if idx <= s.lastIndex() {
			if s.log[idx].SameAs(e) {
				continue // already have it (duplicate or reordered message)
			}
			if idx <= s.commitIndex {
				panic(fmt.Sprintf("server %s: conflicting entry at committed index %d", s.name, idx))
			}
			s.log = s.log[:idx]
			truncated, truncatedTo, added = true, idx-1, nil
		}
		s.log = append(s.log, e)
		added = append(added, e)
	}
	// The MatchIndex below tells the coordinator we store these entries, so
	// they must be on disk first.
	s.persistEntriesLocked(truncatedTo, truncated, added)

	match := args.PrevIndex + uint64(len(args.Entries))
	if c := min(args.CommitIndex, match); c > s.commitIndex {
		s.commitIndex = c
		s.applyCommittedLocked()
	}
	reply.Err, reply.MatchIndex, reply.LastIndex = common.OK, match, s.lastIndex()
	return nil
}
