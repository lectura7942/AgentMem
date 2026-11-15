package server

import (
	"time"

	"agentmem/common"
)

// Normal case only: the view-1 coordinator starts serving right away.
// Failover (collecting backup logs, fencing, the post-promotion wait and the
// read lease) comes in the next commit.

func (s *Server) activate(v common.View) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead.Load() || s.role != rolePrimary || s.ready || s.view.Num != v.Num {
		return
	}
	s.match = make(map[string]uint64)
	s.next = make(map[string]uint64)
	s.confirmed = make(map[string]time.Time)
	s.readyAt = time.Now()
	s.ready = true
	s.startReplicatorsLocked()
	s.advanceCommitLocked()
	s.cond.Broadcast()
}

// leaseValidLocked: no competing coordinator exists without failover yet.
func (s *Server) leaseValidLocked(now time.Time) bool { return true }
