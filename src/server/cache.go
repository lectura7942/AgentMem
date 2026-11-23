package server

import (
	"sync"
	"time"

	"agentmem/common"
)

// Callback invalidation (property 4: once a write is acknowledged, no
// connected client returns the older value from its cache).
//
// A cached Get (GetArgs.Cache) records the client in cachers[key]. When a
// write to the key commits, the coordinator removes those clients from the
// table and starts an invalidation round for that log index. Every reply that
// acknowledges the write, whether to the original request or to a retry found
// in the duplicate table, waits for that round to finish. A client that
// doesn't answer within InvalidateTimeout is marked disconnected by bumping
// its epoch, and the write is acknowledged anyway.
//
// Disconnected clients (property 5): every cached Get and KeepAlive reply
// carries the client's epoch, and a client clears its whole cache when it
// sees the epoch go up. A client that can't reach the coordinator can't renew
// its lease, so it stops serving its cache within CacheLease. Either way it
// serves a value that missed an invalidation for at most CacheLease after the
// write was acknowledged.
//
// The round starts at commit, not when a handler gets around to it. A retry
// could otherwise reply first, before any invalidation was sent. Invalidating
// after commit (not before) matters too: a client invalidated before commit
// could re-read the old committed value and cache it again.
//
// The table is not replicated. A new coordinator starts with it empty, which
// is safe because clients clear their caches on a view change.

// addCacherLocked records that client caches k.
func (s *Server) addCacherLocked(k keyID, client string) {
	if client == "" {
		return
	}
	m := s.cachers[k]
	if m == nil {
		m = make(map[string]bool)
		s.cachers[k] = m
	}
	m[client] = true
}

// resetCallbacksLocked forgets every cacher. Run when becoming coordinator.
func (s *Server) resetCallbacksLocked() {
	s.cachers = make(map[keyID]map[string]bool)
	s.epochs = make(map[string]uint64)
}

// KeepAlive renews a client's cache lease. Like a read, it succeeds only
// while this server may answer reads, so the old coordinator stops renewing
// leases once its own read lease runs out.
func (s *Server) KeepAlive(args *common.KeepAliveArgs, reply *common.KeepAliveReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reply.View = s.view.Num
	if reply.Err = s.checkServingLocked(true); reply.Err != common.OK {
		return nil
	}
	reply.Epoch = s.epochs[args.ClientID]
	return nil
}

// startInvalidationLocked starts invalidating the clients that cache e's key.
// Called as the coordinator applies a committed entry.
func (s *Server) startInvalidationLocked(e common.Entry) {
	k := keyID{e.NS, e.Key}
	targets := s.cachers[k]
	if len(targets) == 0 {
		return
	}
	// They must call Get again to cache the key again, which registers them
	// for the next write.
	delete(s.cachers, k)
	s.invalidating[e.Index] = true
	args := common.InvalidateArgs{NS: e.NS, Key: e.Key, Version: e.Version}
	go s.invalidate(e.Index, targets, args)
}

// invalidate runs one invalidation round without holding s.mu.
func (s *Server) invalidate(idx uint64, targets map[string]bool, args common.InvalidateArgs) {
	deadline := time.Now().Add(s.t.InvalidateTimeout)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var missed []string
	for c := range targets {
		wg.Add(1)
		go func(c string) {
			defer wg.Done()
			if !s.sendInvalidate(c, &args, deadline) {
				mu.Lock()
				missed = append(missed, c)
				mu.Unlock()
			}
		}(c)
	}
	wg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range missed {
		s.epochs[c]++
	}
	delete(s.invalidating, idx)
	s.cond.Broadcast()
}

// sendInvalidate retries Invalidate to client until it is acknowledged or the
// deadline passes.
func (s *Server) sendInvalidate(client string, args *common.InvalidateArgs, deadline time.Time) bool {
	for !s.dead.Load() {
		left := time.Until(deadline)
		if left <= 0 {
			return false
		}
		done := make(chan error, 1)
		go func() {
			var reply common.InvalidateReply
			done <- s.ep.Call(client, "Invalidate", args, &reply)
		}()
		select {
		case err := <-done:
			if err == nil {
				return true
			}
		case <-time.After(left):
			return false
		}
		time.Sleep(time.Millisecond) // the call failed fast; don't spin
	}
	return false
}

// waitAckLocked waits until the write at idx is committed and its
// invalidation round (if any) has finished, so it may be acknowledged.
func (s *Server) waitAckLocked(idx uint64) common.Err {
	if e := s.waitCommitLocked(idx); e != common.OK {
		return e
	}
	for s.invalidating[idx] && !s.dead.Load() {
		s.cond.Wait() // the round always ends within InvalidateTimeout
	}
	return common.OK
}

// Disconnected reports whether client has missed an invalidation since this
// server became coordinator (for tests).
func (s *Server) Disconnected(client string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.epochs[client] > 0
}
