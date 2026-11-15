// Package server implements an AgentMem server. Each server is the
// coordinator, a backup, or idle, depending on the latest view it has heard
// of from the view manager.
//
// Normal case: the coordinator appends each write to its log, sends the log
// to every backup (replicate.go), and acknowledges the write once every
// backup in the view has it ("committed"). Reads are served from the
// committed state.
//
// Failover (activate.go): a promoted backup first collects the backups' log
// suffixes, which also moves every backup into the new view and so fences
// the old coordinator. It then waits PromotionWait before answering anything,
// so the old coordinator's read lease has run out.
package server

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"agentmem/common"
	"agentmem/transport"
)

var errDead = errors.New("server is dead")

type role int

const (
	roleIdle role = iota
	roleBackup
	rolePrimary
)

func (r role) String() string {
	switch r {
	case roleBackup:
		return "backup"
	case rolePrimary:
		return "coordinator"
	default:
		return "idle"
	}
}

type keyID struct{ ns, key string }

type record struct {
	value   []byte
	version uint64
}

type Server struct {
	mu   sync.Mutex
	cond *sync.Cond // broadcast on commit, role change, and kill
	name string
	vm   string
	ep   transport.Endpoint
	t    common.Timing
	dead atomic.Bool

	view     common.View
	viewFull bool // false if only the number/primary were learned from a peer
	role     role
	ready    bool      // coordinator finished activation
	readyAt  time.Time // coordinator answers nothing before this

	log         []common.Entry // log[0] is a sentinel; log[i].Index == i
	commitIndex uint64
	applied     uint64
	kv          map[keyID]record // committed state
	tentVer     map[keyID]uint64 // coordinator only: latest version including uncommitted entries

	// Coordinator only, per backup of the current view.
	match     map[string]uint64    // highest index known to be on the backup
	next      map[string]uint64    // next index to send
	confirmed map[string]time.Time // send time of the latest Replicate the backup accepted in this view
	wake      map[string]chan struct{}
}

func New(name, vm string, ep transport.Endpoint, t common.Timing) *Server {
	s := &Server{
		name:      name,
		vm:        vm,
		ep:        ep,
		t:         t,
		log:       make([]common.Entry, 1),
		kv:        make(map[keyID]record),
		tentVer:   make(map[keyID]uint64),
		match:     make(map[string]uint64),
		next:      make(map[string]uint64),
		confirmed: make(map[string]time.Time),
		wake:      make(map[string]chan struct{}),
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// Start begins pinging the view manager.
func (s *Server) Start() { go s.pingLoop() }

// Kill simulates a crash-stop: the server stops sending and answering.
func (s *Server) Kill() {
	s.dead.Store(true)
	s.mu.Lock()
	s.cond.Broadcast()
	s.mu.Unlock()
}

// Status is a snapshot for tests and the live view.
type Status struct {
	Name        string
	Role        string
	View        uint64
	Ready       bool
	LastIndex   uint64
	CommitIndex uint64
	Applied     uint64
}

func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Status{
		Name: s.name, Role: s.role.String(), View: s.view.Num, Ready: s.ready,
		LastIndex: s.lastIndex(), CommitIndex: s.commitIndex, Applied: s.applied,
	}
}

// AppliedEntries returns a copy of the entries applied so far (property 3).
func (s *Server) AppliedEntries() []common.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]common.Entry(nil), s.log[1:s.applied+1]...)
}

func (s *Server) lastIndex() uint64 { return uint64(len(s.log) - 1) }

// ---- View changes ----

func (s *Server) pingLoop() {
	for !s.dead.Load() {
		s.mu.Lock()
		args := common.PingArgs{Server: s.name, ViewNum: s.view.Num, LastIndex: s.lastIndex()}
		s.mu.Unlock()
		// Ping asynchronously so one lost ping doesn't delay the next.
		go func() {
			var reply common.PingReply
			if err := s.ep.Call(s.vm, "Ping", &args, &reply); err == nil {
				s.updateView(reply.View)
			}
		}()
		time.Sleep(s.t.PingInterval)
	}
}

// updateView applies a view from the view manager.
func (s *Server) updateView(v common.View) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead.Load() || v.Num == 0 || v.Num < s.view.Num || (v.Num == s.view.Num && s.viewFull) {
		return // old or already known (ping replies can arrive out of order)
	}
	wasReadyPrimary := s.role == rolePrimary && s.ready
	s.view = v.Clone()
	s.viewFull = true

	switch {
	case v.Primary == s.name && wasReadyPrimary:
		// Still coordinator; only the backup set shrank. The remaining
		// backups' logs are prefixes of ours, so no activation is needed.
		s.startReplicatorsLocked()
		s.advanceCommitLocked()
	case v.Primary == s.name:
		s.role = rolePrimary
		s.ready = false
		go s.activate(v.Clone())
	case v.IsBackup(s.name):
		s.setRoleLocked(roleBackup)
	default:
		s.setRoleLocked(roleIdle)
	}
	s.cond.Broadcast()
}

func (s *Server) setRoleLocked(r role) {
	s.role = r
	s.ready = false
	s.cond.Broadcast()
}

// adoptViewLocked moves to a newer view learned from that view's coordinator.
// The backup list is filled in by the next ping.
func (s *Server) adoptViewLocked(num uint64, primary string) {
	s.view = common.View{Num: num, Primary: primary}
	s.viewFull = false
	s.setRoleLocked(roleBackup)
}

// ---- Log and state ----

func (s *Server) applyCommittedLocked() {
	for s.applied < s.commitIndex {
		s.applied++
		e := s.log[s.applied]
		s.kv[keyID{e.NS, e.Key}] = record{value: e.Value, version: e.Version}
	}
}

// appendLocked adds a new entry at the end of the coordinator's log.
func (s *Server) appendLocked(e common.Entry) uint64 {
	e.Index = s.lastIndex() + 1
	e.View = s.view.Num
	s.log = append(s.log, e)
	s.tentVer[keyID{e.NS, e.Key}] = e.Version
	for _, ch := range s.wake {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.advanceCommitLocked() // commits immediately when there are no backups
	return e.Index
}

// advanceCommitLocked commits every entry that all backups of the view have.
func (s *Server) advanceCommitLocked() {
	if s.role != rolePrimary || !s.ready {
		return
	}
	c := s.lastIndex()
	for _, b := range s.view.Backups {
		if s.match[b] < c {
			c = s.match[b]
		}
	}
	if c > s.commitIndex {
		s.commitIndex = c
		s.applyCommittedLocked()
		s.cond.Broadcast()
	}
}

// waitCommitLocked blocks until idx is committed, this server stops being
// coordinator, or WriteTimeout passes.
func (s *Server) waitCommitLocked(idx uint64) common.Err {
	deadline := time.Now().Add(s.t.WriteTimeout)
	timer := time.AfterFunc(s.t.WriteTimeout, func() {
		s.mu.Lock()
		s.cond.Broadcast()
		s.mu.Unlock()
	})
	defer timer.Stop()
	for {
		if s.dead.Load() || s.role != rolePrimary {
			return common.ErrWrongServer
		}
		if s.commitIndex >= idx {
			return common.OK
		}
		if !time.Now().Before(deadline) {
			return common.ErrTimeout
		}
		s.cond.Wait()
	}
}

// ---- Client operations (coordinator only) ----

// checkServingLocked reports whether the coordinator may answer now. Reads
// also need a valid lease so a fenced coordinator can't return stale data.
func (s *Server) checkServingLocked(read bool) common.Err {
	if s.role != rolePrimary {
		return common.ErrWrongServer
	}
	now := time.Now()
	if !s.ready || now.Before(s.readyAt) {
		return common.ErrNotReady
	}
	if read && !s.leaseValidLocked(now) {
		return common.ErrNotReady
	}
	return common.OK
}

// Get serves both Get and StrongGet; the client cache (Sprint 2) is what
// makes Get different.
func (s *Server) Get(args *common.GetArgs, reply *common.GetReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reply.View = s.view.Num
	if reply.Err = s.checkServingLocked(true); reply.Err != common.OK {
		return nil
	}
	rec, ok := s.kv[keyID{args.NS, args.Key}]
	if !ok {
		reply.Err = common.ErrNoKey
		return nil
	}
	reply.Value = append([]byte(nil), rec.value...)
	reply.Version = rec.version
	return nil
}

func (s *Server) Put(args *common.PutArgs, reply *common.PutReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reply.View = s.view.Num
	if reply.Err = s.checkServingLocked(false); reply.Err != common.OK {
		return nil
	}
	k := keyID{args.NS, args.Key}
	ver := s.tentVer[k] + 1
	idx := s.appendLocked(common.Entry{
		Kind: common.OpSet, NS: args.NS, Key: args.Key, Value: args.Value,
		Version: ver, ClientID: args.ClientID, Seq: args.Seq,
	})
	if reply.Err = s.waitCommitLocked(idx); reply.Err == common.OK {
		reply.Version = ver
	}
	return nil
}

// CAS is decided here, against the latest version including uncommitted
// entries; the log only records the result. Either way the reply waits until
// everything the decision depended on is committed.
func (s *Server) CAS(args *common.CASArgs, reply *common.CASReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reply.View = s.view.Num
	if reply.Err = s.checkServingLocked(false); reply.Err != common.OK {
		return nil
	}
	k := keyID{args.NS, args.Key}
	cur := s.tentVer[k]
	if cur != args.ExpectedVersion {
		// A failed CAS is a read, so it needs the lease too.
		if reply.Err = s.checkServingLocked(true); reply.Err != common.OK {
			return nil
		}
		if reply.Err = s.waitCommitLocked(s.lastIndex()); reply.Err == common.OK {
			reply.Version = cur
		}
		return nil
	}
	idx := s.appendLocked(common.Entry{
		Kind: common.OpSet, NS: args.NS, Key: args.Key, Value: args.Value,
		Version: cur + 1, ClientID: args.ClientID, Seq: args.Seq,
	})
	if reply.Err = s.waitCommitLocked(idx); reply.Err == common.OK {
		reply.Swapped = true
		reply.Version = cur + 1
	}
	return nil
}
