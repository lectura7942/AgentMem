package client

import (
	"errors"
	"sync"
	"testing"
	"time"

	"agentmem/common"
	"agentmem/transport"
)

// === Fake Endpoint ===

// call records one RPC the clerk made
type call struct {
	to     string // Node the clerk called
	method string // RPC method name. eg) "Put"
	args   any    // Pointer the clerk passed in. eg) *common.PutArgs
}

// handler answers RPCs for one fake node.
// Returning an error simulates a lost request or reply. Returning nil with reply.Err set simulates a server that answered with an error code
type handler func(method string, args, reply any) error

// fakeEndpoint implements transport.Endpoint. Each test scripts what every node replies,
// so client behavior can be checked without a real cluster or random network timing
type fakeEndpoint struct {
	mux      sync.Mutex         // Lock to protect handlers and calls
	handlers map[string]handler // Node name: handler. A node with no handler is unreachable
	calls    []call             // Every call the clerk made, in order
}

func newFake() *fakeEndpoint {
	return &fakeEndpoint{handlers: make(map[string]handler)}
}

// handle sets the handler for node. A nil handler makes the node unreachable
func (f *fakeEndpoint) handle(node string, h handler) {
	f.mux.Lock()
	defer f.mux.Unlock()
	if h == nil {
		delete(f.handlers, node)
	} else {
		f.handlers[node] = h
	}
}

// Call records the call, then runs the node's handler outside the lock so a handler can call handle()
func (f *fakeEndpoint) Call(to, method string, args, reply any) error {
	f.mux.Lock()
	f.calls = append(f.calls, call{to: to, method: method, args: args})
	h, ok := f.handlers[to]
	f.mux.Unlock()

	if !ok {
		return transport.ErrUnreachable
	}
	return h(method, args, reply)
}

// countCalls returns how many calls the clerk made to node
func (f *fakeEndpoint) countCalls(node string) int {
	f.mux.Lock()
	defer f.mux.Unlock()
	count := 0
	for _, c := range f.calls {
		if c.to == node {
			count += 1
		}
	}
	return count
}

// fixedViewVM returns a view manager handler that always names primary as the coordinator
func fixedViewVM(primary string) handler {
	return func(method string, args, reply any) error {
		reply.(*common.GetViewReply).View = common.View{Num: 1, Primary: primary}
		return nil
	}
}

// newTestClerk returns a clerk on f that finds the coordinator through "vm".
// RetryInterval is shortened so retry tests run fast
func newTestClerk(f *fakeEndpoint) *Clerk {
	ck := New(f, "vm", "a1")
	ck.RetryInterval = time.Millisecond
	return ck
}

// === Basic Reply Handling ===

// Put returns the version the coordinator assigned
func TestPutReturnsVersion(t *testing.T) {
	f := newFake()
	f.handle("vm", fixedViewVM("s1"))
	f.handle("s1", func(method string, args, reply any) error {
		r := reply.(*common.PutReply)
		r.Err = common.OK
		r.Version = 7
		return nil
	})
	ck := newTestClerk(f)

	v, err := ck.Put("notes", "budget", []byte("2000"))
	if err != nil || v != 7 {
		t.Fatalf("Put = %d, %v; want 7, nil", v, err)
	}
}

// StrongGet returns the coordinator's value and version unchanged
func TestStrongGetValue(t *testing.T) {
	f := newFake()
	f.handle("vm", fixedViewVM("s1"))
	f.handle("s1", func(method string, args, reply any) error {
		r := reply.(*common.GetReply)
		r.Err = common.OK
		r.Value = []byte("2000")
		r.Version = 3
		return nil
	})
	ck := newTestClerk(f)

	val, ver, err := ck.StrongGet("notes", "budget")
	if err != nil || string(val) != "2000" || ver != 3 {
		t.Fatalf("StrongGet = %q, %d, %v; want \"2000\", 3, nil", val, ver, err)
	}
}

// ErrNoKey is a final answer: the clerk returns ErrNotFound without retrying
func TestStrongGetMissingKey(t *testing.T) {
	f := newFake()
	f.handle("vm", fixedViewVM("s1"))
	f.handle("s1", func(method string, args, reply any) error {
		reply.(*common.GetReply).Err = common.ErrNoKey
		return nil
	})
	ck := newTestClerk(f)

	val, _, err := ck.StrongGet("notes", "missing")
	if !errors.Is(err, ErrNotFound) || val != nil {
		t.Fatalf("StrongGet = %q, %v; want nil, ErrNotFound", val, err)
	}
	if n := f.countCalls("s1"); n != 1 {
		t.Fatalf("clerk called s1 %d times; ErrNoKey must not be retried", n)
	}
}

// CAS passes Swapped and Version through. A failed CAS is a normal answer, not an error
func TestCAS(t *testing.T) {
	tests := []struct {
		name    string
		swapped bool   // What the coordinator replies
		version uint64 // New version on a swap, current version otherwise
	}{
		{name: "swapped", swapped: true, version: 2},
		{name: "not swapped", swapped: false, version: 5},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake()
			f.handle("vm", fixedViewVM("s1"))
			f.handle("s1", func(method string, args, reply any) error {
				r := reply.(*common.CASReply)
				r.Err = common.OK
				r.Swapped = tc.swapped
				r.Version = tc.version
				return nil
			})
			ck := newTestClerk(f)

			ok, ver, err := ck.CAS("tasks", "t1", 1, []byte("a1"))
			if err != nil || ok != tc.swapped || ver != tc.version {
				t.Fatalf("CAS = %v, %d, %v; want %v, %d, nil", ok, ver, err, tc.swapped, tc.version)
			}
		})
	}
}

// === Retries and Coordinator Discovery ===

// changeableVM is a view manager whose coordinator a test can change mid-run
type changeableVM struct {
	mux     sync.Mutex // Lock to protect num and primary
	num     uint64     // Current view number
	primary string     // Coordinator named in every GetView reply
}

// setPrimary starts a new view with primary as the coordinator
func (vm *changeableVM) setPrimary(primary string) {
	vm.mux.Lock()
	defer vm.mux.Unlock()
	vm.num += 1
	vm.primary = primary
}

// handler answers GetView with the current view
func (vm *changeableVM) handler() handler {
	return func(method string, args, reply any) error {
		vm.mux.Lock()
		defer vm.mux.Unlock()
		reply.(*common.GetViewReply).View = common.View{Num: vm.num, Primary: vm.primary}
		return nil
	}
}

// After a failover the old coordinator replies ErrWrongServer. The clerk asks the view manager again and retries at the new coordinator
func TestFollowsNewCoordinator(t *testing.T) {
	f := newFake()
	vm := &changeableVM{num: 1, primary: "s1"}
	f.handle("vm", vm.handler())
	f.handle("s1", func(method string, args, reply any) error {
		// s1 was replaced: from now on the view manager names s2
		vm.setPrimary("s2")
		reply.(*common.GetReply).Err = common.ErrWrongServer
		return nil
	})
	f.handle("s2", func(method string, args, reply any) error {
		r := reply.(*common.GetReply)
		r.Err = common.OK
		r.Value = []byte("from s2")
		r.Version = 4
		return nil
	})
	ck := newTestClerk(f)

	val, ver, err := ck.StrongGet("notes", "budget")
	if err != nil || string(val) != "from s2" || ver != 4 {
		t.Fatalf("StrongGet = %q, %d, %v; want \"from s2\", 4, nil", val, ver, err)
	}
	if n1, n2 := f.countCalls("s1"), f.countCalls("s2"); n1 != 1 || n2 != 1 {
		t.Fatalf("clerk called s1 %d times and s2 %d times; want 1 each", n1, n2)
	}
}

// ErrNotReady, ErrTimeout and lost messages are temporary: the clerk retries the same coordinator until it answers OK
func TestRetriesUntilOK(t *testing.T) {
	tests := []struct {
		name string
		fail func(r *common.PutReply) error // How s1 fails one attempt
	}{
		{name: "ErrNotReady", fail: func(r *common.PutReply) error {
			r.Err = common.ErrNotReady
			return nil
		}},
		{name: "ErrTimeout", fail: func(r *common.PutReply) error {
			r.Err = common.ErrTimeout
			return nil
		}},
		{name: "lost message", fail: func(r *common.PutReply) error {
			return transport.ErrUnreachable
		}},
	}
	const failures = 2 // s1 fails this many attempts, then answers OK

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake()
			f.handle("vm", fixedViewVM("s1"))
			attempts := 0 // Only the clerk's goroutine runs the handler, so no lock is needed
			f.handle("s1", func(method string, args, reply any) error {
				attempts += 1
				r := reply.(*common.PutReply)
				if attempts <= failures {
					return tc.fail(r)
				}
				r.Err = common.OK
				r.Version = 1
				return nil
			})
			ck := newTestClerk(f)

			v, err := ck.Put("notes", "budget", []byte("2000"))
			if err != nil || v != 1 {
				t.Fatalf("Put = %d, %v; want 1, nil", v, err)
			}
			if n := f.countCalls("s1"); n != failures+1 {
				t.Fatalf("clerk called s1 %d times; want %d", n, failures+1)
			}
		})
	}
}

// If the view manager is unreachable, the clerk keeps retrying the coordinator it already knows
func TestKeepsPrimaryWhenVMDown(t *testing.T) {
	f := newFake()
	f.handle("vm", fixedViewVM("s1"))
	attempts := 0
	f.handle("s1", func(method string, args, reply any) error {
		attempts += 1
		r := reply.(*common.PutReply)
		// Fail the second Put's first attempt, so the clerk tries to refresh the view
		if attempts == 2 {
			r.Err = common.ErrNotReady
			return nil
		}
		r.Err = common.OK
		r.Version = 1
		return nil
	})
	ck := newTestClerk(f)

	// The first Put teaches the clerk that s1 is the coordinator
	if _, err := ck.Put("notes", "budget", []byte("2000")); err != nil {
		t.Fatalf("first Put: %v", err)
	}

	// The refresh after the failed attempt can't reach the view manager, so the clerk must keep s1
	f.handle("vm", nil)
	if _, err := ck.Put("notes", "budget", []byte("1500")); err != nil {
		t.Fatalf("Put with the view manager down: %v", err)
	}
	if n := f.countCalls("s1"); n != 3 {
		t.Fatalf("clerk called s1 %d times; want 3", n)
	}
}

// When nothing answers, the clerk gives up with ErrUnavailable once Timeout passes
func TestUnavailableAfterTimeout(t *testing.T) {
	tests := []struct {
		name string
		vm   handler // nil makes the view manager unreachable
	}{
		{name: "coordinator unreachable", vm: fixedViewVM("s1")}, // s1 has no handler
		{name: "view manager unreachable", vm: nil},              // The clerk never learns a coordinator
	}
	timeout := 100 * time.Millisecond

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake()
			f.handle("vm", tc.vm)
			ck := newTestClerk(f)
			ck.Timeout = timeout

			start := time.Now()
			_, err := ck.Put("notes", "budget", []byte("2000"))
			elapsed := time.Since(start)

			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("Put err = %v; want ErrUnavailable", err)
			}
			// The deadline is checked after each attempt, so the clerk may run one retry past Timeout.
			// The upper bound is loose so a slow machine doesn't fail the test
			if elapsed < timeout || elapsed > timeout+200*time.Millisecond {
				t.Fatalf("Put gave up after %v; want about %v", elapsed, timeout)
			}
		})
	}
}

// === Sequence Numbers ===

// seqOf returns the client ID and sequence number carried in a client RPC's args
func seqOf(args any) (string, uint64) {
	switch a := args.(type) {
	case *common.GetArgs:
		return a.ClientID, a.Seq
	case *common.PutArgs:
		return a.ClientID, a.Seq
	case *common.CASArgs:
		return a.ClientID, a.Seq
	}
	return "", 0
}

// Every retry of one operation carries the same Seq, so the Sprint 2 duplicate table can recognize it as one operation.
// The next operation gets a larger Seq, even if it is a different kind of operation
func TestSeqStableAcrossRetries(t *testing.T) {
	f := newFake()
	f.handle("vm", fixedViewVM("s1"))
	// Recorded when each call arrives, not read from f.calls afterwards: retries share one args pointer,
	// so reading it later would only show the final value
	var ids []string
	var seqs []uint64
	f.handle("s1", func(method string, args, reply any) error {
		id, seq := seqOf(args)
		ids = append(ids, id)
		seqs = append(seqs, seq)
		switch r := reply.(type) {
		case *common.PutReply:
			// Fail the Put's first two attempts so it is retried
			if len(seqs) <= 2 {
				r.Err = common.ErrNotReady
				return nil
			}
			r.Err = common.OK
		case *common.CASReply:
			r.Err = common.OK
			r.Swapped = true
		}
		return nil
	})
	ck := newTestClerk(f)

	if _, err := ck.Put("notes", "budget", []byte("2000")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, _, err := ck.CAS("tasks", "t1", 0, []byte("a1")); err != nil {
		t.Fatalf("CAS: %v", err)
	}

	if len(seqs) != 4 {
		t.Fatalf("s1 got %d calls; want 3 for the Put and 1 for the CAS", len(seqs))
	}
	putSeq, casSeq := seqs[0], seqs[3]
	if seqs[1] != putSeq || seqs[2] != putSeq {
		t.Fatalf("Put attempts used Seq %v; every retry must reuse %d", seqs[:3], putSeq)
	}
	if casSeq <= putSeq {
		t.Fatalf("CAS Seq %d is not greater than Put Seq %d", casSeq, putSeq)
	}
	for i, id := range ids {
		if id != "a1" {
			t.Fatalf("call %d carried ClientID %q; want \"a1\"", i, id)
		}
	}
}

// === Cache and invalidation ===

// cachingS1 answers Get with the current value and version of one key and counts the Gets.
// It also records whether each Get asked to be registered as a cacher
type cachingS1 struct {
	mux     sync.Mutex
	value   string
	version uint64
	gets    int
	cache   []bool
	// view and epoch are put in every Get and KeepAlive reply
	view, epoch uint64
	// keepAliveDown makes KeepAlive calls fail as if the coordinator were unreachable
	keepAliveDown bool
	// beforeReply, if set, runs after the value is read but before the reply returns,
	// so a test can deliver an invalidation while a Get reply is in flight
	beforeReply func()
}

func (s *cachingS1) set(value string, version uint64) {
	s.mux.Lock()
	defer s.mux.Unlock()
	s.value, s.version = value, version
}

func (s *cachingS1) setViewEpoch(view, epoch uint64) {
	s.mux.Lock()
	defer s.mux.Unlock()
	s.view, s.epoch = view, epoch
}

func (s *cachingS1) handler() handler {
	return func(method string, args, reply any) error {
		switch r := reply.(type) {
		case *common.GetReply:
			s.mux.Lock()
			s.gets++
			s.cache = append(s.cache, args.(*common.GetArgs).Cache)
			r.Err, r.Value, r.Version = common.OK, []byte(s.value), s.version
			r.View, r.Epoch = s.view, s.epoch
			hook := s.beforeReply
			s.mux.Unlock()
			if hook != nil {
				hook()
			}
		case *common.PutReply:
			s.mux.Lock()
			s.version++
			s.value = string(args.(*common.PutArgs).Value)
			r.Err, r.Version = common.OK, s.version
			s.mux.Unlock()
		case *common.KeepAliveReply:
			s.mux.Lock()
			defer s.mux.Unlock()
			if s.keepAliveDown {
				return transport.ErrUnreachable
			}
			r.Err, r.View, r.Epoch = common.OK, s.view, s.epoch
		}
		return nil
	}
}

func (s *cachingS1) getCount() int {
	s.mux.Lock()
	defer s.mux.Unlock()
	return s.gets
}

func newCachingClerk(t *testing.T) (*Clerk, *cachingS1) {
	t.Helper()
	f := newFake()
	f.handle("vm", fixedViewVM("s1"))
	s1 := &cachingS1{value: "2000", version: 1, view: 1}
	f.handle("s1", s1.handler())
	ck := newTestClerk(f)
	t.Cleanup(ck.Close)
	return ck, s1
}

func mustGet(t *testing.T, ck *Clerk, want string, wantVer uint64) {
	t.Helper()
	val, ver, err := ck.Get("notes", "budget")
	if err != nil || string(val) != want || ver != wantVer {
		t.Fatalf("Get = %q, %d, %v; want %q, %d, nil", val, ver, err, want, wantVer)
	}
}

// The second Get is served from the cache without asking the coordinator,
// and the first one asks the coordinator to register the clerk as a cacher
func TestGetCachesValue(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	mustGet(t, ck, "2000", 1)
	mustGet(t, ck, "2000", 1)
	if n := s1.getCount(); n != 1 {
		t.Fatalf("coordinator got %d Gets; want 1 (second Get is a cache hit)", n)
	}
	if !s1.cache[0] {
		t.Fatalf("cached Get sent Cache=false; the coordinator would never invalidate it")
	}
	if hits, misses := ck.CacheStats(); hits != 1 || misses != 1 {
		t.Fatalf("CacheStats = %d hits, %d misses; want 1, 1", hits, misses)
	}
}

// StrongGet always asks the coordinator and doesn't register as a cacher
func TestStrongGetSkipsCache(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	mustGet(t, ck, "2000", 1)
	if _, _, err := ck.StrongGet("notes", "budget"); err != nil {
		t.Fatalf("StrongGet: %v", err)
	}
	if n := s1.getCount(); n != 2 {
		t.Fatalf("coordinator got %d Gets; want 2 (StrongGet skips the cache)", n)
	}
	if s1.cache[1] {
		t.Fatalf("StrongGet sent Cache=true")
	}
}

// After Invalidate, the next Get goes to the coordinator and sees the new value
func TestInvalidateForcesMiss(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	mustGet(t, ck, "2000", 1)
	s1.set("1500", 2)
	if err := ck.Invalidate(&common.InvalidateArgs{NS: "notes", Key: "budget", Version: 2}, &common.InvalidateReply{}); err != nil {
		t.Fatalf("Invalidate: %v", err)
	}
	mustGet(t, ck, "1500", 2)
	if n := s1.getCount(); n != 2 {
		t.Fatalf("coordinator got %d Gets; want 2", n)
	}
}

// An invalidation can overtake a Get reply that carries the old value.
// The Get still returns that value, but it must not be cached, or it would be served after the write was acknowledged
func TestLateReplyNotCached(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	first := true
	s1.beforeReply = func() {
		if first {
			first = false
			s1.set("1500", 2)
			ck.Invalidate(&common.InvalidateArgs{NS: "notes", Key: "budget", Version: 2}, &common.InvalidateReply{})
		}
	}
	mustGet(t, ck, "2000", 1) // the in-flight reply, read before the write
	mustGet(t, ck, "1500", 2) // must not come from the cache
	if n := s1.getCount(); n != 2 {
		t.Fatalf("coordinator got %d Gets; want 2 (the late reply must not be cached)", n)
	}
}

// A clerk's own Put drops its cached copy, without waiting for an invalidation
func TestOwnWriteDropsCache(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	mustGet(t, ck, "2000", 1)
	if _, err := ck.Put("notes", "budget", []byte("1500")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	mustGet(t, ck, "1500", 2)
	if n := s1.getCount(); n != 2 {
		t.Fatalf("coordinator got %d Gets; want 2", n)
	}
}

// === Cache lease and disconnect epoch ===

// Without a successful KeepAlive, the cache stops serving CacheLease after the Get that filled it
func TestCacheExpiresWithoutKeepAlive(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	ck.CacheLease = 30 * time.Millisecond
	s1.keepAliveDown = true
	mustGet(t, ck, "2000", 1)
	mustGet(t, ck, "2000", 1) // hit, within the lease
	time.Sleep(40 * time.Millisecond)
	mustGet(t, ck, "2000", 1)
	if n := s1.getCount(); n != 2 {
		t.Fatalf("coordinator got %d Gets; want 2 (the expired cache must not serve)", n)
	}
}

// Successful KeepAlives keep the cache serving long past one CacheLease
func TestKeepAliveRenewsLease(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	ck.CacheLease = 50 * time.Millisecond
	ck.KeepAliveInterval = 5 * time.Millisecond
	mustGet(t, ck, "2000", 1)
	time.Sleep(150 * time.Millisecond)
	mustGet(t, ck, "2000", 1)
	if n := s1.getCount(); n != 1 {
		t.Fatalf("coordinator got %d Gets; want 1 (KeepAlive should keep the cache valid)", n)
	}
}

// When the coordinator reports a higher disconnect epoch (the clerk missed an invalidation),
// the clerk clears its cache even though its lease is still valid
func TestEpochBumpClearsCache(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	ck.CacheLease = time.Second
	ck.KeepAliveInterval = 5 * time.Millisecond
	mustGet(t, ck, "2000", 1)
	s1.set("1500", 2) // a write whose invalidation this clerk missed
	s1.setViewEpoch(1, 1)
	time.Sleep(30 * time.Millisecond) // a few KeepAlives
	mustGet(t, ck, "1500", 2)
	if n := s1.getCount(); n != 2 {
		t.Fatalf("coordinator got %d Gets; want 2 (the epoch bump must clear the cache)", n)
	}
}

// A newer view also clears the cache
func TestNewerViewClearsCache(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	ck.CacheLease = time.Second
	ck.KeepAliveInterval = 5 * time.Millisecond
	mustGet(t, ck, "2000", 1)
	s1.set("1500", 2)
	s1.setViewEpoch(2, 0) // a new coordinator; its epochs restart at 0
	time.Sleep(30 * time.Millisecond)
	mustGet(t, ck, "1500", 2)
	if n := s1.getCount(); n != 2 {
		t.Fatalf("coordinator got %d Gets; want 2 (a newer view must clear the cache)", n)
	}
}

// A Get reply from an older view than the clerk has already seen is returned but not cached
func TestOlderViewReplyNotCached(t *testing.T) {
	ck, s1 := newCachingClerk(t)
	s1.keepAliveDown = true
	s1.setViewEpoch(2, 0)
	mustGet(t, ck, "2000", 1) // the clerk now knows view 2
	ck.Invalidate(&common.InvalidateArgs{NS: "notes", Key: "budget", Version: 1}, &common.InvalidateReply{})
	s1.setViewEpoch(1, 0) // e.g. a late reply from the old coordinator
	mustGet(t, ck, "2000", 1)
	mustGet(t, ck, "2000", 1)
	if n := s1.getCount(); n != 3 {
		t.Fatalf("coordinator got %d Gets; want 3 (an old-view reply must not be cached)", n)
	}
}
