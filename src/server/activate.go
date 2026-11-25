package server

import (
	"sync"
	"time"

	"agentmem/common"
)

// Why failover is safe:
//
//  1. Writes are acknowledged only once every backup of the view has them,
//     and the new coordinator was a backup of the old view, so it has every
//     acknowledged write.
//  2. Every backup's log is a prefix of the old coordinator's log, so the
//     longest log among the new view's backups contains all the others.
//     Activation adopts that longest log.
//  3. FetchLog moves each backup into the new view, after which it rejects
//     Replicate from the old coordinator. The old coordinator can no longer
//     commit, so it can no longer acknowledge writes.
//  4. The old coordinator answers reads only while every backup confirmed
//     its view within LeaseTimeout. Every confirmation happened before
//     activation, and the new coordinator answers nothing until
//     PromotionWait > LeaseTimeout after activation, so the two never answer
//     at the same time.
//  5. Client caches (property 6): the old coordinator renews a client's
//     cache lease (KeepAlive, cached Get) only while its own read lease is
//     valid, so before activation + LeaseTimeout. The client's lease runs
//     CacheLease from the renewal's send time, which is no later. So every
//     lease granted in the old view has ended by activation + LeaseTimeout +
//     CacheLease < activation + PromotionWait, before the new coordinator
//     acknowledges anything. Leases granted later come from the new view,
//     and a client that sees a newer view clears its cache first.

// activate turns a promoted backup into a working coordinator for view v.
func (s *Server) activate(v common.View) {
	s.mu.Lock()
	from := s.lastIndex() + 1
	s.mu.Unlock()

	type result struct {
		reply common.FetchLogReply
		sent  time.Time
	}
	results := make(map[string]result)

	for len(results) < len(v.Backups) {
		if !s.stillActivating(v.Num) {
			return
		}
		// Decide who to ask before starting any fetch: the fetches write
		// results concurrently, so the loop below must not read it.
		var pending []string
		for _, b := range v.Backups {
			if _, done := results[b]; !done {
				pending = append(pending, b)
			}
		}
		var mu sync.Mutex
		var wg sync.WaitGroup
		fenced := false
		for _, b := range pending {
			wg.Add(1)
			go func(b string) {
				defer wg.Done()
				args := common.FetchLogArgs{View: v.Num, Primary: s.name, FromIndex: from}
				sent := time.Now()
				var reply common.FetchLogReply
				if err := s.ep.Call(b, "FetchLog", &args, &reply); err != nil {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				switch reply.Err {
				case common.OK:
					results[b] = result{reply, sent}
				case common.ErrStaleView:
					fenced = true
				}
			}(b)
		}
		wg.Wait()
		if fenced {
			// A newer view already exists; give up and wait for the next ping.
			s.mu.Lock()
			if s.role == rolePrimary && !s.ready && s.view.Num == v.Num {
				s.setRoleLocked(roleIdle)
			}
			s.mu.Unlock()
			return
		}
		if len(results) < len(v.Backups) {
			// A backup is unreachable. Keep trying; if it is dead the view
			// manager will drop it and we will be activated for that view.
			time.Sleep(s.t.ReplicateInterval)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead.Load() || s.role != rolePrimary || s.ready || s.view.Num != v.Num {
		return
	}

	// Adopt the longest log (step 2 above).
	var longest []common.Entry
	commit := s.commitIndex
	for _, r := range results {
		if len(r.reply.Entries) > len(longest) {
			longest = r.reply.Entries
		}
		if r.reply.CommitIndex > commit {
			commit = r.reply.CommitIndex
		}
	}
	var adopted []common.Entry
	for _, e := range longest {
		if e.Index == s.lastIndex()+1 {
			s.log = append(s.log, e)
			adopted = append(adopted, e)
		}
	}
	// Some adopted entries may commit as soon as we serve, so they must be
	// on our disk first, like entries we append ourselves.
	s.persistEntriesLocked(0, false, adopted)

	// Caches from earlier views are cleared by their clients, so start with
	// an empty callback table (and don't invalidate for a stale one).
	s.resetCallbacksLocked()

	s.match = make(map[string]uint64)
	s.next = make(map[string]uint64)
	s.confirmed = make(map[string]time.Time)
	// Joining servers must catch up again with this coordinator's log.
	s.caughtUp = make(map[string]bool)
	for b, r := range results {
		m := min(r.reply.LastIndex, s.lastIndex())
		s.match[b] = m
		s.next[b] = m + 1
		s.confirmed[b] = r.sent
	}

	if commit > s.lastIndex() {
		commit = s.lastIndex()
	}
	if commit > s.commitIndex {
		s.commitIndex = commit
		s.applyCommittedLocked()
	}

	// Rebuild each key's latest version and each client's latest write,
	// counting uncommitted entries: an entry inherited from the old
	// coordinator's log may be a write whose client is about to retry it.
	s.rebuildTentativeLocked()

	// Wait out the leases an earlier coordinator granted (step 4 and 5
	// above). Only a fresh view 1 has no earlier coordinator. A server
	// restarted from disk may return into its own old view, even view 1,
	// after every server crashed: its earlier incarnation then granted read
	// and cache leases it no longer knows about (its table of cachers and
	// their epochs is gone), so it must wait them out too.
	s.readyAt = time.Now()
	if v.Num > 1 || s.restarted {
		s.readyAt = s.readyAt.Add(s.t.PromotionWait)
	}
	s.ready = true
	s.startReplicatorsLocked()
	s.advanceCommitLocked()
	s.cond.Broadcast()
}

func (s *Server) stillActivating(vnum uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.dead.Load() && s.role == rolePrimary && !s.ready && s.view.Num == vnum
}

// FetchLog is the backup side of activation: join the new view and return
// the log suffix the new coordinator may be missing.
func (s *Server) FetchLog(args *common.FetchLogArgs, reply *common.FetchLogReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if args.View < s.view.Num {
		reply.Err, reply.View = common.ErrStaleView, s.view.Num
		return nil
	}
	if args.View > s.view.Num {
		s.adoptViewLocked(args.View, args.Primary)
	}
	reply.View = s.view.Num
	if s.role != roleBackup || s.view.Primary != args.Primary {
		reply.Err = common.ErrWrongServer
		return nil
	}
	// A backup restarted into the view it crashed in (after every server
	// crashed) drops its stale uncommitted entries now, before reporting
	// LastIndex: the coordinator takes that as how far we match its log, and
	// would otherwise count entries the first Replicate is about to trim.
	// Safe: the activating coordinator holds every acknowledged write in its
	// own log, which is never trimmed, and re-sends what we drop.
	s.trimLocked()
	// Never return snapshot placeholders. (A new coordinator's log already
	// reaches past any backup's snapshot index, since snapshots only cover
	// committed entries, so this clamp is a safeguard.)
	if from := max(args.FromIndex, s.logStart); from >= 1 && from <= s.lastIndex() {
		reply.Entries = append([]common.Entry(nil), s.log[from:]...)
	}
	reply.Err, reply.LastIndex, reply.CommitIndex = common.OK, s.lastIndex(), s.commitIndex
	return nil
}

// leaseValidLocked: every backup of the view accepted a message from us in
// this view within the last LeaseTimeout.
func (s *Server) leaseValidLocked(now time.Time) bool {
	for _, b := range s.view.Backups {
		c, ok := s.confirmed[b]
		if !ok || now.Sub(c) >= s.t.LeaseTimeout {
			return false
		}
	}
	return true
}
