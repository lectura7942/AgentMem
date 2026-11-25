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
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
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
	// roleJoining: in the view's Joining list. Accepts replication like a
	// backup, but is never asked to serve or be promoted.
	roleJoining
)

func (r role) String() string {
	switch r {
	case roleBackup:
		return "backup"
	case rolePrimary:
		return "coordinator"
	case roleJoining:
		return "joining"
	default:
		return "idle"
	}
}

type keyID struct{ ns, key string }

// record is a key's committed state: a plain value, or a list built by Append.
// A key keeps the type of its first write; writing it as the other type is
// refused with ErrWrongType, so a list's version always equals its length.
type record struct {
	value   []byte
	version uint64
	isList  bool
	items   [][]byte
}

// dupRecord is a client's latest logged write and its result, so a retry of
// that write gets the original reply instead of being applied again.
type dupRecord struct {
	seq     uint64
	index   uint64 // log index of the write
	version uint64 // the key's version after the write (the reply)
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
	logStart    uint64         // first real entry; earlier ones are placeholders covered by a snapshot (snapshot.go)
	commitIndex uint64
	applied     uint64
	kv          map[keyID]record // committed state
	tentVer     map[keyID]uint64 // coordinator only: latest version including uncommitted entries
	tentList    map[keyID]bool   // coordinator only: key is a list, including uncommitted entries

	// Duplicate table (exactly-once). dups is built by applying committed
	// entries, so every replica has it and it survives failover. tentDups is
	// the coordinator's copy that also counts uncommitted entries, so a retry
	// that arrives before the original commits waits for it instead of
	// logging a second entry.
	dups     map[string]dupRecord
	tentDups map[string]dupRecord

	// Coordinator only: callback invalidation of client caches (cache.go).
	cachers      map[keyID]map[string]bool // clients caching each key
	invalidating map[uint64]bool           // log indexes whose invalidation round is running
	epochs       map[string]uint64         // per client: invalidations it missed (its disconnect epoch)

	// Coordinator only, per backup or joining server of the current view.
	match     map[string]uint64    // highest index known to be on the backup
	next      map[string]uint64    // next index to send
	confirmed map[string]time.Time // send time of the latest Replicate the backup accepted in this view
	wake      map[string]chan struct{}
	// caughtUp: joining servers that held every committed entry when last
	// checked. From then on the coordinator commits nothing they lack, so
	// they may become backups; reported to the view manager in each ping.
	caughtUp map[string]bool

	// trimmed is false while this server has been outside the view (idle,
	// or just restarted). Its log may then end with uncommitted entries from
	// an old view that no current coordinator has. The first Replicate it
	// accepts drops them before it acknowledges anything (see Replicate).
	trimmed bool

	// restarted: this server was rebuilt from an existing data directory,
	// so an earlier incarnation of it may have been coordinator, possibly of
	// the very view it returns into. See activate.
	restarted bool

	// Durability (storage.go). wal is nil for an in-memory server, and is
	// closed and set to nil by Kill, so a killed server never writes again.
	wal        *wal
	walDir     string // where the WAL and the snapshot file live
	syncWrites bool
	walCommit  uint64 // highest commit record written
	// checkpointEvery: take a checkpoint once this many entries were applied
	// since the last one (checkpoint.go). 0 never checkpoints.
	checkpointEvery uint64
}

// Options configure a server's persistence.
type Options struct {
	// Dir holds the server's WAL and snapshot. Empty keeps everything in
	// memory, so nothing survives a crash.
	Dir string
	// NoSync skips fsync. Entries still reach the OS, which is enough for an
	// in-process crash but not a machine crash; for benchmarks only.
	NoSync bool
	// CheckpointEvery: with a Dir, write the applied state as a snapshot and
	// drop the log entries it covers, from memory and from the WAL, once this
	// many entries were applied since the last checkpoint. 0 never
	// checkpoints, so the log and the WAL keep every entry.
	CheckpointEvery uint64
}

// New returns an in-memory server.
func New(name, vm string, ep transport.Endpoint, t common.Timing) *Server {
	s, err := NewWithOptions(name, vm, ep, t, Options{})
	if err != nil {
		panic(err) // unreachable without a Dir
	}
	return s
}

// NewWithOptions returns a server that, if opts.Dir is set, first recovers
// its log from the WAL there and applies it up to the last commit record.
// A recovered server starts idle, like any other, and learns its role from
// the view manager.
func NewWithOptions(name, vm string, ep transport.Endpoint, t common.Timing, opts Options) (*Server, error) {
	s := newServer(name, vm, ep, t)
	if opts.Dir == "" {
		return s, nil
	}
	// An existing WAL means an earlier incarnation ran on this directory.
	if _, err := os.Stat(filepath.Join(opts.Dir, walFile)); err == nil {
		s.restarted = true
	}
	// A snapshot, if any, comes first; the WAL continues from its index.
	snap, err := readSnapshotFile(opts.Dir)
	if err != nil {
		return nil, fmt.Errorf("server %s: %w", name, err)
	}
	var base uint64
	if snap != nil {
		s.restoreSnapshotLocked(*snap) // no lock needed yet: nothing else has s
		base = snap.Index
	}
	w, rec, err := openWALFrom(opts.Dir, base)
	if err != nil {
		return nil, fmt.Errorf("server %s: %w", name, err)
	}
	s.wal, s.walDir, s.syncWrites = w, opts.Dir, !opts.NoSync
	s.checkpointEvery = opts.CheckpointEvery
	s.log = append(s.log, rec.entries...)
	s.walCommit = rec.commit
	s.commitIndex = rec.commit
	s.applyCommittedLocked()
	return s, nil
}

func newServer(name, vm string, ep transport.Endpoint, t common.Timing) *Server {
	s := &Server{
		name:         name,
		vm:           vm,
		ep:           ep,
		t:            t,
		log:          make([]common.Entry, 1),
		logStart:     1,
		kv:           make(map[keyID]record),
		tentVer:      make(map[keyID]uint64),
		tentList:     make(map[keyID]bool),
		dups:         make(map[string]dupRecord),
		tentDups:     make(map[string]dupRecord),
		cachers:      make(map[keyID]map[string]bool),
		invalidating: make(map[uint64]bool),
		epochs:       make(map[string]uint64),
		match:        make(map[string]uint64),
		next:         make(map[string]uint64),
		confirmed:    make(map[string]time.Time),
		wake:         make(map[string]chan struct{}),
		caughtUp:     make(map[string]bool),
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// Start begins pinging the view manager.
func (s *Server) Start() { go s.pingLoop() }

// Kill simulates a crash-stop: the server stops sending and answering, and
// closes its WAL so a server restarted on the same directory owns the file.
// Every write to the WAL happens under s.mu, so once Kill holds s.mu no
// handler is midway through one; handlers check dead after locking.
func (s *Server) Kill() {
	s.dead.Store(true)
	s.mu.Lock()
	if s.wal != nil {
		s.wal.close()
		s.wal = nil
	}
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
	LogStart    uint64 // > 1 once a snapshot was installed
}

func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Status{
		Name: s.name, Role: s.role.String(), View: s.view.Num, Ready: s.ready,
		LastIndex: s.lastIndex(), CommitIndex: s.commitIndex, Applied: s.applied,
		LogStart: s.logStart,
	}
}

// AppliedEntries returns a copy of the entries applied so far (property 3).
// Entries covered by an installed snapshot are not included: the result
// starts at Status().LogStart.
func (s *Server) AppliedEntries() []common.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.applied < s.logStart {
		return nil
	}
	return append([]common.Entry(nil), s.log[s.logStart:s.applied+1]...)
}

func (s *Server) lastIndex() uint64 { return uint64(len(s.log) - 1) }

// ---- View changes ----

func (s *Server) pingLoop() {
	for !s.dead.Load() {
		s.mu.Lock()
		args := common.PingArgs{Server: s.name, ViewNum: s.view.Num, LastIndex: s.lastIndex()}
		if s.role == rolePrimary && s.ready {
			for j := range s.caughtUp {
				args.CaughtUp = append(args.CaughtUp, j)
			}
		}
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
		// Still coordinator; only membership changed (a backup left, a
		// server joined, or a caught-up joiner became a backup). Backups'
		// and caught-up joiners' logs are prefixes of ours, so no
		// activation is needed.
		s.startReplicatorsLocked()
		s.advanceCommitLocked()
	case v.Primary == s.name:
		s.role = rolePrimary
		s.ready = false
		go s.activate(v.Clone())
	case v.IsBackup(s.name):
		s.setRoleLocked(roleBackup)
	case v.IsJoining(s.name):
		s.setRoleLocked(roleJoining)
	default:
		s.setRoleLocked(roleIdle)
	}
	s.cond.Broadcast()
}

func (s *Server) setRoleLocked(r role) {
	s.role = r
	s.ready = false
	if r == roleIdle {
		// Out of the view: whatever we hold beyond our commit index may be
		// stale by the time we rejoin.
		s.trimmed = false
	}
	s.cond.Broadcast()
}

// trimLocked drops uncommitted entries left from before this server last
// left the view (or crashed). Committed entries are kept: they are on every
// later coordinator's log. Run before acknowledging the first Replicate of a
// joining stint, so it never undoes an entry a coordinator counted.
func (s *Server) trimLocked() {
	if s.trimmed {
		return
	}
	s.trimmed = true
	if s.lastIndex() > s.commitIndex {
		s.log = s.log[:s.commitIndex+1]
		s.persistEntriesLocked(s.commitIndex, true, nil)
	}
}

// adoptViewLocked moves to a newer view learned from that view's coordinator.
// The backup list is filled in by the next ping.
func (s *Server) adoptViewLocked(num uint64, primary string) {
	s.view = common.View{Num: num, Primary: primary}
	s.viewFull = false
	s.setRoleLocked(roleBackup)
}

// ---- Log and state ----

// persistEntriesLocked writes entries to the WAL and fsyncs, so they survive
// a crash. Callers count the entries as stored only after this returns. A
// disk error is outside our failure model, so it stops the process.
func (s *Server) persistEntriesLocked(truncatedTo uint64, truncated bool, entries []common.Entry) {
	if s.wal == nil || (!truncated && len(entries) == 0) {
		return
	}
	if truncated {
		s.wal.addTruncate(truncatedTo)
	}
	for _, e := range entries {
		s.wal.addEntry(e)
	}
	if err := s.wal.flush(s.syncWrites); err != nil {
		panic(fmt.Sprintf("server %s: wal write: %v", s.name, err))
	}
}

func (s *Server) applyCommittedLocked() {
	if s.wal != nil && s.commitIndex > s.walCommit {
		s.wal.addCommit(s.commitIndex)
		if err := s.wal.flush(false); err != nil {
			panic(fmt.Sprintf("server %s: wal write: %v", s.name, err))
		}
		s.walCommit = s.commitIndex
	}
	for s.applied < s.commitIndex {
		s.applied++
		e := s.log[s.applied]
		k := keyID{e.NS, e.Key}
		switch e.Kind {
		case common.OpAppend:
			rec := s.kv[k]
			rec.isList = true
			rec.items = append(rec.items, e.Value)
			rec.version = e.Version
			s.kv[k] = rec
		default:
			s.kv[k] = record{value: e.Value, version: e.Version}
		}
		recordDup(s.dups, e)
		if s.role == rolePrimary {
			s.startInvalidationLocked(e)
		}
	}
	s.maybeCheckpointLocked()
}

// recordDup notes e as its client's latest write. Seqs only grow per client,
// so an entry with an older Seq never replaces a newer one.
func recordDup(t map[string]dupRecord, e common.Entry) {
	if e.ClientID == "" {
		return
	}
	if old, ok := t[e.ClientID]; ok && old.seq >= e.Seq {
		return
	}
	t[e.ClientID] = dupRecord{seq: e.Seq, index: e.Index, version: e.Version}
}

// rebuildTentativeLocked recomputes tentVer and tentDups from the committed
// state plus the uncommitted log entries. Run when becoming coordinator.
func (s *Server) rebuildTentativeLocked() {
	s.tentVer = make(map[keyID]uint64, len(s.kv))
	s.tentList = make(map[keyID]bool)
	for k, rec := range s.kv {
		s.tentVer[k] = rec.version
		if rec.isList {
			s.tentList[k] = true
		}
	}
	s.tentDups = make(map[string]dupRecord, len(s.dups))
	for c, d := range s.dups {
		s.tentDups[c] = d
	}
	for i := s.applied + 1; i <= s.lastIndex(); i++ {
		s.noteTentativeLocked(s.log[i])
	}
}

// noteTentativeLocked updates the coordinator's view of the latest state,
// including uncommitted entries, with e.
func (s *Server) noteTentativeLocked(e common.Entry) {
	k := keyID{e.NS, e.Key}
	s.tentVer[k] = e.Version
	if e.Kind == common.OpAppend {
		s.tentList[k] = true
	}
	recordDup(s.tentDups, e)
}

// appendLocked adds a new entry at the end of the coordinator's log.
func (s *Server) appendLocked(e common.Entry) uint64 {
	e.Index = s.lastIndex() + 1
	e.View = s.view.Num
	s.log = append(s.log, e)
	// On disk before it can commit: the coordinator's copy counts too.
	s.persistEntriesLocked(0, false, []common.Entry{e})
	s.noteTentativeLocked(e)
	for _, ch := range s.wake {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.advanceCommitLocked() // commits immediately when there are no backups
	return e.Index
}

// advanceCommitLocked commits every entry that all backups of the view, and
// all caught-up joining servers, have.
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
	for j := range s.caughtUp {
		if s.match[j] < c {
			c = s.match[j]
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
	// dead is rechecked under the lock: a handler that was waiting for it
	// while Kill closed the WAL must not log an entry that never reaches disk.
	if s.dead.Load() || s.role != rolePrimary {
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

// checkDupLocked reports whether (client, seq) is a write the coordinator
// has already logged (ok=true, OK) or one older than the client's latest
// logged write (ok=true, ErrOldRequest). ok=false means it is new.
// One table entry per client is enough because a Clerk runs one operation at
// a time and its Seqs only grow: once a client sends Seq n+1 it has stopped
// waiting for any reply to Seq n or earlier.
func (s *Server) checkDupLocked(client string, seq uint64) (common.Err, bool) {
	d, ok := s.tentDups[client]
	switch {
	case client == "" || !ok || seq > d.seq:
		return common.OK, false
	case seq == d.seq:
		return common.OK, true
	default:
		return common.ErrOldRequest, true
	}
}

// dupReplyLocked waits until the client's logged write is committed and
// returns its original result. It may still be uncommitted: the first try
// timed out, or a new coordinator inherited it from the old one's log.
func (s *Server) dupReplyLocked(client string) (common.Err, uint64) {
	d := s.tentDups[client]
	if e := s.waitAckLocked(d.index); e != common.OK {
		return e, 0
	}
	return common.OK, d.version
}

// refuseLocked answers a write that the coordinator decided not to log (a
// failed CAS, or a key of the wrong type) and returns why, or the error that
// stopped it. Refusing is a read of the key's state, so it needs the read
// lease, and it waits until every entry the decision saw is committed:
// otherwise a client could see state that a failover later loses.
func (s *Server) refuseLocked(why common.Err) common.Err {
	if e := s.checkServingLocked(true); e != common.OK {
		return e
	}
	if e := s.waitCommitLocked(s.lastIndex()); e != common.OK {
		return e
	}
	return why
}

// Get serves both Get and StrongGet. A cached Get (args.Cache) also records
// the client as caching the key, so the next write to it invalidates the
// client before it is acknowledged.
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
	if rec.isList {
		reply.Err = common.ErrWrongType // read lists with Scan
		return nil
	}
	if args.Cache {
		s.addCacherLocked(keyID{args.NS, args.Key}, args.ClientID)
		reply.Epoch = s.epochs[args.ClientID]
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
	if d, ok := s.checkDupLocked(args.ClientID, args.Seq); ok {
		if reply.Err = d; reply.Err == common.OK {
			reply.Err, reply.Version = s.dupReplyLocked(args.ClientID)
		}
		return nil
	}
	k := keyID{args.NS, args.Key}
	if s.tentList[k] {
		reply.Err = s.refuseLocked(common.ErrWrongType)
		return nil
	}
	ver := s.tentVer[k] + 1
	idx := s.appendLocked(common.Entry{
		Kind: common.OpSet, NS: args.NS, Key: args.Key, Value: args.Value,
		Version: ver, ClientID: args.ClientID, Seq: args.Seq,
	})
	if reply.Err = s.waitAckLocked(idx); reply.Err == common.OK {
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
	// A logged CAS always swapped, so a retry of one reports Swapped. A CAS
	// that failed wrote nothing and is just re-run (it is only a read).
	if d, ok := s.checkDupLocked(args.ClientID, args.Seq); ok {
		if reply.Err = d; reply.Err == common.OK {
			reply.Err, reply.Version = s.dupReplyLocked(args.ClientID)
			reply.Swapped = reply.Err == common.OK
		}
		return nil
	}
	k := keyID{args.NS, args.Key}
	if s.tentList[k] {
		reply.Err = s.refuseLocked(common.ErrWrongType)
		return nil
	}
	cur := s.tentVer[k]
	if cur != args.ExpectedVersion {
		if reply.Err = s.refuseLocked(common.OK); reply.Err == common.OK {
			reply.Version = cur
		}
		return nil
	}
	idx := s.appendLocked(common.Entry{
		Kind: common.OpSet, NS: args.NS, Key: args.Key, Value: args.Value,
		Version: cur + 1, ClientID: args.ClientID, Seq: args.Seq,
	})
	if reply.Err = s.waitAckLocked(idx); reply.Err == common.OK {
		reply.Swapped = true
		reply.Version = cur + 1
	}
	return nil
}

// Append adds an item to a list key. It takes the same path as Put: one log
// entry, the duplicate table for retries, and a reply only once committed.
func (s *Server) Append(args *common.AppendArgs, reply *common.AppendReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reply.View = s.view.Num
	if reply.Err = s.checkServingLocked(false); reply.Err != common.OK {
		return nil
	}
	if d, ok := s.checkDupLocked(args.ClientID, args.Seq); ok {
		if reply.Err = d; reply.Err == common.OK {
			reply.Err, reply.Index = s.dupReplyLocked(args.ClientID)
		}
		return nil
	}
	k := keyID{args.NS, args.Key}
	if s.tentVer[k] > 0 && !s.tentList[k] {
		reply.Err = s.refuseLocked(common.ErrWrongType)
		return nil
	}
	idx := s.tentVer[k] + 1 // only appends write a list, so version == length
	logIdx := s.appendLocked(common.Entry{
		Kind: common.OpAppend, NS: args.NS, Key: args.Key, Value: args.Value,
		Version: idx, ClientID: args.ClientID, Seq: args.Seq,
	})
	if reply.Err = s.waitAckLocked(logIdx); reply.Err == common.OK {
		reply.Index = idx
	}
	return nil
}

// Scan returns every committed key in a namespace that starts with a prefix,
// sorted by key. Like StrongGet it is served only by the coordinator under a
// valid read lease, so it is never stale.
func (s *Server) Scan(args *common.ScanArgs, reply *common.ScanReply) error {
	if s.dead.Load() {
		return errDead
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reply.View = s.view.Num
	if reply.Err = s.checkServingLocked(true); reply.Err != common.OK {
		return nil
	}
	for k, rec := range s.kv {
		if k.ns != args.NS || !strings.HasPrefix(k.key, args.Prefix) {
			continue
		}
		kv := common.KV{Key: k.key, Version: rec.version, IsList: rec.isList}
		if rec.isList {
			// Copy the slice header: the reply is encoded after s.mu is
			// released, while later appends may reuse the backing array.
			kv.Items = append([][]byte(nil), rec.items...)
		} else {
			kv.Value = append([]byte(nil), rec.value...)
		}
		reply.KVs = append(reply.KVs, kv)
	}
	sort.Slice(reply.KVs, func(i, j int) bool { return reply.KVs[i].Key < reply.KVs[j].Key })
	return nil
}
