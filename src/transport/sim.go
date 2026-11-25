// Package transport defines how AgentMem nodes call each other and provides
// an in-memory network that injects the faults in our failure model: dropped,
// delayed, duplicated and reordered messages, partitions, and dead nodes.
package transport

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

// Endpoint is one node's handle for calling other nodes.
type Endpoint interface {
	// Call invokes method on the node named to. args and reply are pointers.
	// A non-nil error means no reply arrived; the request may or may not
	// have run on the receiver.
	Call(to, method string, args, reply any) error
}

// ErrUnreachable is returned when a request or its reply is lost.
var ErrUnreachable = errors.New("transport: unreachable or timed out")

// Faults are applied independently to every call.
type Faults struct {
	DropRequest float64 // probability the request is lost
	DropReply   float64 // probability the reply is lost (request did run)
	Duplicate   float64 // probability the request is delivered twice
	MinDelay    time.Duration
	MaxDelay    time.Duration // each direction gets a delay in [Min, Max]; random delays reorder messages
}

// Network is an in-memory network of named nodes. Handlers are looked up by
// method name on the node's receiver and must have the net/rpc signature
// func(args *A, reply *R) error. Arguments and replies are gob-copied so
// nodes never share memory.
type Network struct {
	mu       sync.Mutex
	rng      *rand.Rand
	nodes    map[string]reflect.Value
	disabled map[string]bool
	group    map[string]int     // partition group; nodes not listed are in group 0
	cut      map[[2]string]bool // single links cut in both directions (Cut)
	faults   Faults
	timeout  time.Duration
	calls    atomic.Int64
}

func NewNetwork(seed int64) *Network {
	return &Network{
		rng:      rand.New(rand.NewSource(seed)),
		nodes:    make(map[string]reflect.Value),
		disabled: make(map[string]bool),
		group:    make(map[string]int),
		cut:      make(map[[2]string]bool),
		timeout:  50 * time.Millisecond,
	}
}

// SetTimeout sets how long a caller waits before giving up on a lost message.
func (n *Network) SetTimeout(d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.timeout = d
}

// AddNode registers rcvr as the handler for node name.
func (n *Network) AddNode(name string, rcvr any) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[name] = reflect.ValueOf(rcvr)
}

// SetEnabled cuts a node off from everyone (false) or reconnects it (true).
func (n *Network) SetEnabled(name string, on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disabled[name] = !on
}

// Partition puts each listed group in its own partition. Nodes not listed
// share one remaining partition. Calling Partition replaces any earlier one.
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.group = make(map[string]int)
	for i, g := range groups {
		for _, name := range g {
			n.group[name] = i + 1
		}
	}
}

// Cut blocks the single link between a and b in both directions, leaving
// each able to reach everyone else. Unlike Partition, this can express a
// non-transitive failure, e.g. a coordinator that lost only its link to the
// view manager. Heal removes cuts too.
func (n *Network) Cut(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[[2]string{a, b}] = true
	n.cut[[2]string{b, a}] = true
}

// Heal removes all partitions and cut links.
func (n *Network) Heal() {
	n.Partition()
	n.mu.Lock()
	n.cut = make(map[[2]string]bool)
	n.mu.Unlock()
}

func (n *Network) SetFaults(f Faults) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.faults = f
}

// Calls returns how many calls have been attempted.
func (n *Network) Calls() int64 { return n.calls.Load() }

// Endpoint returns the calling handle for the node (or client) named name.
// Clients do not need to be registered with AddNode to make calls.
func (n *Network) Endpoint(name string) Endpoint {
	return &simEndpoint{net: n, name: name}
}

func (n *Network) reachableLocked(a, b string) bool {
	return !n.disabled[a] && !n.disabled[b] && n.group[a] == n.group[b] && !n.cut[[2]string{a, b}]
}

func (n *Network) reachable(a, b string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.reachableLocked(a, b)
}

func (n *Network) chanceLocked(p float64) bool {
	return p > 0 && n.rng.Float64() < p
}

func (n *Network) delayLocked() time.Duration {
	f := n.faults
	if f.MaxDelay <= f.MinDelay {
		return f.MinDelay
	}
	return f.MinDelay + time.Duration(n.rng.Int63n(int64(f.MaxDelay-f.MinDelay)))
}

type simEndpoint struct {
	net  *Network
	name string
}

func (e *simEndpoint) Call(to, method string, args, reply any) error {
	n := e.net
	n.calls.Add(1)

	n.mu.Lock()
	rcvr, known := n.nodes[to]
	ok := known && n.reachableLocked(e.name, to)
	timeout := n.timeout
	dropReq := n.chanceLocked(n.faults.DropRequest)
	dropRep := n.chanceLocked(n.faults.DropReply)
	dup := n.chanceLocked(n.faults.Duplicate)
	reqDelay, repDelay, dupDelay := n.delayLocked(), n.delayLocked(), n.delayLocked()
	n.mu.Unlock()

	if !ok || dropReq {
		time.Sleep(timeout)
		return ErrUnreachable
	}
	data, err := encode(args)
	if err != nil {
		return err
	}
	time.Sleep(reqDelay)
	if !n.reachable(e.name, to) { // partitioned while in flight
		time.Sleep(timeout)
		return ErrUnreachable
	}
	if dup {
		go func() {
			time.Sleep(dupDelay)
			invoke(rcvr, method, data) // reply discarded
		}()
	}
	out, herr := invoke(rcvr, method, data)
	time.Sleep(repDelay)
	if dropRep || !n.reachable(e.name, to) {
		time.Sleep(timeout)
		return ErrUnreachable
	}
	if herr != nil {
		return herr
	}
	return gob.NewDecoder(bytes.NewReader(out)).Decode(reply)
}

func encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, fmt.Errorf("transport: encode: %w", err)
	}
	return buf.Bytes(), nil
}

// invoke runs method on rcvr with gob-encoded args and returns the
// gob-encoded reply, or the handler's error.
func invoke(rcvr reflect.Value, method string, data []byte) ([]byte, error) {
	m := rcvr.MethodByName(method)
	if !m.IsValid() {
		return nil, fmt.Errorf("transport: no method %q", method)
	}
	mt := m.Type()
	if mt.NumIn() != 2 || mt.NumOut() != 1 ||
		mt.In(0).Kind() != reflect.Pointer || mt.In(1).Kind() != reflect.Pointer {
		return nil, fmt.Errorf("transport: method %q has the wrong signature", method)
	}
	argp := reflect.New(mt.In(0).Elem())
	if err := gob.NewDecoder(bytes.NewReader(data)).DecodeValue(argp); err != nil {
		return nil, fmt.Errorf("transport: decode args: %w", err)
	}
	replyp := reflect.New(mt.In(1).Elem())
	res := m.Call([]reflect.Value{argp, replyp})
	if err, _ := res[0].Interface().(error); err != nil {
		return nil, err
	}
	return encode(replyp.Interface())
}
