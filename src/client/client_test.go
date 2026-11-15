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
