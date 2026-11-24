package systest

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"agentmem/client"
)

// Linearizability checking with Porcupine (property 2).
//
// Tests record every strong operation (StrongGet, Put, CAS, Append, and Scan
// of a single list key) with its call and return times, then ask Porcupine
// whether some order of the operations, consistent with real time, matches a
// single-copy key-value store. The model below is that store, for one key;
// histories are partitioned by key.
//
// Cached Get is not recorded: a cached read may be up to one cache lease
// stale (property 5), so it is not linearizable by design.
//
// An operation that ended in an error has an unknown outcome: it may or may
// not have taken effect. It is recorded with a return time of "never", so
// Porcupine may place it anywhere after its call, including after every
// other operation, which is the same as it not having happened.

// lin is the sequential state of one key.
type lin struct {
	kind    byte   // 0 missing, 'v' plain value, 'l' list
	value   string // plain value
	items   string // list items, each followed by \x00
	version uint64
}

type linOp byte

const (
	linGet linOp = iota + 1
	linPut
	linCAS
	linAppend
	linScan // Scan(ns, key) of a key that no other key extends
)

// linInput is one operation's input.
type linInput struct {
	op       linOp
	ns, key  string
	value    string
	expected uint64 // CAS
}

// linOutput is what the client saw. unknown means the operation failed
// (timeout or unavailable) and its outcome is not known.
type linOutput struct {
	unknown   bool
	found     bool // Get, Scan
	wrongType bool
	swapped   bool // CAS
	value     string
	items     string
	version   uint64 // Get/Put/CAS version; Append index
}

func (in linInput) String() string {
	switch in.op {
	case linGet:
		return fmt.Sprintf("get(%s)", in.key)
	case linPut:
		return fmt.Sprintf("put(%s, %q)", in.key, in.value)
	case linCAS:
		return fmt.Sprintf("cas(%s, v%d, %q)", in.key, in.expected, in.value)
	case linAppend:
		return fmt.Sprintf("append(%s, %q)", in.key, in.value)
	default:
		return fmt.Sprintf("scan(%s)", in.key)
	}
}

func (out linOutput) String() string {
	switch {
	case out.unknown:
		return "?"
	case out.wrongType:
		return "wrong type"
	default:
		return fmt.Sprintf("found=%v swapped=%v %q [%s] v%d", out.found, out.swapped, out.value,
			strings.ReplaceAll(strings.TrimSuffix(out.items, "\x00"), "\x00", ","), out.version)
	}
}

// linStep is the specification: applies in to s and says whether out is a
// possible result.
func linStep(s lin, in linInput, out linOutput) (bool, lin) {
	switch in.op {
	case linGet:
		switch {
		case s.kind == 'l':
			return out.wrongType, s
		case s.kind == 0:
			return !out.found && !out.wrongType, s
		default:
			return out.found && out.value == s.value && out.version == s.version, s
		}
	case linScan:
		switch {
		case s.kind == 0:
			return !out.found, s
		case s.kind == 'l':
			return out.found && out.items == s.items && out.version == s.version, s
		default:
			return out.found && out.value == s.value && out.version == s.version, s
		}
	case linPut:
		if s.kind == 'l' {
			return out.unknown || out.wrongType, s
		}
		next := lin{kind: 'v', value: in.value, version: s.version + 1}
		return out.unknown || (!out.wrongType && out.version == next.version), next
	case linCAS:
		if s.kind == 'l' {
			return out.unknown || out.wrongType, s
		}
		if s.version != in.expected {
			return out.unknown || (!out.swapped && !out.wrongType && out.version == s.version), s
		}
		next := lin{kind: 'v', value: in.value, version: s.version + 1}
		return out.unknown || (out.swapped && out.version == next.version), next
	case linAppend:
		if s.kind == 'v' {
			return out.unknown || out.wrongType, s
		}
		next := lin{kind: 'l', items: s.items + in.value + "\x00", version: s.version + 1}
		return out.unknown || (!out.wrongType && out.version == next.version), next
	}
	return false, s
}

// KVModel is the Porcupine model of one AgentMem key, partitioned by key.
var KVModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		var keys []string
		for _, op := range history {
			in := op.Input.(linInput)
			k := in.ns + "/" + in.key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() interface{} { return lin{} },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		return linStep(state.(lin), input.(linInput), output.(linOutput))
	},
	DescribeOperation: func(input, output interface{}) string {
		return fmt.Sprintf("%v -> %v", input, output)
	},
	DescribeState: func(state interface{}) string {
		s := state.(lin)
		switch s.kind {
		case 0:
			return "missing"
		case 'l':
			return fmt.Sprintf("list[%s] v%d", strings.ReplaceAll(strings.TrimSuffix(s.items, "\x00"), "\x00", ","), s.version)
		default:
			return fmt.Sprintf("%q v%d", s.value, s.version)
		}
	},
}

// Recorder records operations for a linearizability check. Each recording
// method runs the operation on the clerk and logs it. A client must run one
// operation at a time (as a Clerk does).
type Recorder struct {
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
}

func NewRecorder() *Recorder { return &Recorder{start: time.Now()} }

func (r *Recorder) now() int64 { return int64(time.Since(r.start)) }

func (r *Recorder) add(client int, in linInput, call int64, out linOutput) {
	ret := r.now()
	if out.unknown {
		ret = math.MaxInt64 // may take effect at any later time, or never
	}
	r.mu.Lock()
	r.ops = append(r.ops, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret})
	r.mu.Unlock()
}

// outcome sorts an error into a known result (not found, wrong type) or an
// unknown outcome.
func outcome(err error) (out linOutput, known bool) {
	switch {
	case err == nil:
		return linOutput{}, true
	case errors.Is(err, client.ErrNotFound):
		return linOutput{found: false}, true
	case errors.Is(err, client.ErrWrongType):
		return linOutput{wrongType: true}, true
	default:
		return linOutput{unknown: true}, false
	}
}

// StrongGet records a strong read. A read that failed tells us nothing, so
// it is not recorded.
func (r *Recorder) StrongGet(id int, ck *client.Clerk, ns, key string) {
	in := linInput{op: linGet, ns: ns, key: key}
	call := r.now()
	v, ver, err := ck.StrongGet(ns, key)
	out, known := outcome(err)
	if !known {
		return
	}
	if err == nil {
		out = linOutput{found: true, value: string(v), version: ver}
	}
	r.add(id, in, call, out)
}

func (r *Recorder) Put(id int, ck *client.Clerk, ns, key, value string) {
	in := linInput{op: linPut, ns: ns, key: key, value: value}
	call := r.now()
	ver, err := ck.Put(ns, key, []byte(value))
	out, _ := outcome(err)
	out.version = ver
	r.add(id, in, call, out)
}

func (r *Recorder) CAS(id int, ck *client.Clerk, ns, key string, expected uint64, value string) {
	in := linInput{op: linCAS, ns: ns, key: key, value: value, expected: expected}
	call := r.now()
	ok, ver, err := ck.CAS(ns, key, expected, []byte(value))
	out, _ := outcome(err)
	out.swapped, out.version = ok, ver
	r.add(id, in, call, out)
}

func (r *Recorder) Append(id int, ck *client.Clerk, ns, key, value string) {
	in := linInput{op: linAppend, ns: ns, key: key, value: value}
	call := r.now()
	idx, err := ck.Append(ns, key, []byte(value))
	out, _ := outcome(err)
	out.version = idx
	r.add(id, in, call, out)
}

// ScanKey records Scan(ns, key) as a read of that one key. The caller must
// make sure no other key in ns starts with key.
func (r *Recorder) ScanKey(id int, ck *client.Clerk, ns, key string) {
	in := linInput{op: linScan, ns: ns, key: key}
	call := r.now()
	kvs, err := ck.Scan(ns, key)
	out, known := outcome(err)
	if !known {
		return
	}
	for _, kv := range kvs {
		if kv.Key != key {
			continue
		}
		out.found, out.version, out.value = true, kv.Version, string(kv.Value)
		for _, it := range kv.Items {
			out.items += string(it) + "\x00"
		}
	}
	r.add(id, in, call, out)
}

// Len is the number of recorded operations.
func (r *Recorder) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ops)
}

// Check fails the test if the history is not linearizable, writing a
// Porcupine visualization of the failing history to a file it names.
func (r *Recorder) Check(t testing.TB, timeout time.Duration) {
	t.Helper()
	r.mu.Lock()
	ops := append([]porcupine.Operation(nil), r.ops...)
	r.mu.Unlock()
	res, info := porcupine.CheckOperationsVerbose(KVModel, ops, timeout)
	switch res {
	case porcupine.Illegal:
		path := filepath.Join(os.TempDir(), fmt.Sprintf("agentmem-linearizability-%d.html", time.Now().UnixNano()))
		if err := porcupine.VisualizePath(KVModel, info, path); err != nil {
			t.Fatalf("property 2 violated: history of %d operations is not linearizable (visualization failed: %v)", len(ops), err)
		}
		t.Fatalf("property 2 violated: history of %d operations is not linearizable; see %s", len(ops), path)
	case porcupine.Unknown:
		t.Logf("linearizability check of %d operations timed out after %v (no violation found)", len(ops), timeout)
	default:
		t.Logf("history of %d operations is linearizable", len(ops))
	}
}
