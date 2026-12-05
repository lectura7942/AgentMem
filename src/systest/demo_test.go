package systest

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
	"agentmem/server"
	"agentmem/transport"
)

// === Demo: a shared purchase budget, first normal, then under failures ===
//
// A planner keeps a team's purchase budget in AgentMem (namespace "budget")
// while two workers read it.
//
// TestDemo is the short demo (2-3 minutes): a normal Put step by step (the
// commit rule), a Put while a worker caches the value (invalidation before
// the ack), a coordinator crash mid-Put, and that server restarting from
// disk and rejoining.
//
// TestDemoStudy is the long version for studying. It adds entries until the
// servers checkpoint, then injects every failure mode AgentMem handles, once
// each: lost and duplicated messages, a coordinator crash, a restart from
// disk, a backup crash mid-write, a network partition, a client cut off from
// the coordinator, a view manager crash, and every server crashing at once.
//
// It is a normal test with assertions. When AGENTMEM_DEMO_HTML names a file,
// it also writes a page that replays the run, showing each server's KV,
// snapshot and WAL files and each client's cache at every step (demo/run.sh).

//go:embed demo_template.html
var demoTemplate string

const (
	demoNS              = "budget"
	demoCheckpointEvery = 6                     // each server checkpoints every 6 applied entries
	demoWALShown        = 16                    // WAL entries shown per server
	demoHop             = 10 * time.Millisecond // message delay while a Put is shown step by step
)

var demoServerNames = []string{"s1", "s2", "s3"}

// The failure modes each run covers, in order, ticked as each one is shown.
var demoShortFailures = []string{"Coordinator crashes", "Crashed server restarts from disk"}

var demoAllFailures = []string{
	"Lost and duplicated messages",
	"Coordinator crashes",
	"Crashed server restarts from disk",
	"Backup crashes mid-write",
	"Network partition",
	"Client cut off from the coordinator",
	"View manager crashes",
	"Every server crashes at once",
}

type demoServer struct {
	Name      string    `json:"name"`
	Role      string    `json:"role"` // coordinator, backup, joining, idle, crashed
	Last      uint64    `json:"last"`
	Commit    uint64    `json:"commit"`
	KV        []demoKV  `json:"kv"`        // committed state in memory
	SnapIndex uint64    `json:"snapIndex"` // snapshot file on disk: the index it covers (0: none)
	SnapKV    []demoKV  `json:"snapKV"`    // and the state it holds
	WAL       []demoWAL `json:"wal"`       // the last demoWALShown entries in the WAL file
	WALTotal  int       `json:"walTotal"`  // entries in the WAL file
	WALCommit uint64    `json:"walCommit"` // highest commit record in the WAL file
}

type demoKV struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	Version uint64 `json:"version"`
}

type demoWAL struct {
	Index uint64 `json:"index"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

type demoClient struct {
	Name   string   `json:"name"`
	Hits   uint64   `json:"hits"`
	Misses uint64   `json:"misses"`
	Cache  []demoKV `json:"cache"` // what a cached Get would return now
}

type demoCover struct {
	Name string `json:"name"`
	Done bool   `json:"done"`
}

// demoBoard is everything the page draws, copied into every event.
type demoBoard struct {
	View    common.View  `json:"view"`
	Servers []demoServer `json:"servers"`
	Clients []demoClient `json:"clients"`
	Cover   []demoCover  `json:"cover"`
}

type demoEvent struct {
	T     int64     `json:"t"`     // ms since the start of the run
	Phase string    `json:"phase"` // the step of the story
	Kind  string    `json:"kind"`  // op, ok, step, cache, kill, restart, view, ckpt, info
	Actor string    `json:"actor"`
	Text  string    `json:"text"`
	Board demoBoard `json:"board"`
}

// demoSig is what the poller compares to notice a server changing.
type demoSig struct {
	s                      *server.Server
	role                   string
	last, commit, logStart uint64
}

type demoRecorder struct {
	t     *testing.T
	c     *Cluster
	start time.Time

	mu      sync.Mutex // guards the fields below, and serializes events
	phase   string
	detail  bool // the poller narrates every append and commit
	covered map[string]bool
	servers map[string]*server.Server
	crashed map[string]bool
	clerks  map[string]*client.Clerk
	clients []string
	events  []demoEvent

	failures []string // the failure modes this run covers

	// pause is held by the poller while it looks at the cluster, and taken
	// by the test while it replaces a server or the view manager.
	pause sync.RWMutex
	// Poller state, touched only by the poller goroutine.
	sigs   map[string]demoSig
	caches map[string]map[string]bool
	view   uint64
}

func (r *demoRecorder) setPhase(p string) {
	r.mu.Lock()
	r.phase = p
	r.mu.Unlock()
	r.t.Logf("── %s ──", p)
}

// startFailure starts the next failure phase.
func (r *demoRecorder) startFailure(title string) {
	r.setPhase("Failure: " + title)
}

func (r *demoRecorder) setDetail(on bool) {
	r.mu.Lock()
	r.detail = on
	r.mu.Unlock()
}

func (r *demoRecorder) setCrashed(name string, crashed bool) {
	r.mu.Lock()
	r.crashed[name] = crashed
	r.mu.Unlock()
}

func (r *demoRecorder) server(name string) *server.Server {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.servers[name]
}

// replace swaps in a server rebuilt from disk; the test holds r.pause.
func (r *demoRecorder) replace(name string, s *server.Server) {
	r.mu.Lock()
	r.servers[name] = s
	r.crashed[name] = false
	r.mu.Unlock()
}

func (r *demoRecorder) cover(name string) {
	r.mu.Lock()
	r.covered[name] = true
	r.mu.Unlock()
	r.emit("info", "covered", "✓ "+name)
}

// emit records an event with a copy of the board at this moment.
func (r *demoRecorder) emit(kind, actor, text string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ev := demoEvent{T: time.Since(r.start).Milliseconds(), Phase: r.phase, Kind: kind, Actor: actor, Text: text, Board: r.boardLocked()}
	r.events = append(r.events, ev)
	r.t.Logf("[%5dms] %-9s %s", ev.T, actor, text)
}

func (r *demoRecorder) boardLocked() demoBoard {
	b := demoBoard{View: r.c.View().Clone()}
	for _, name := range demoServerNames {
		s := r.servers[name]
		st := s.Status()
		ds := demoServer{Name: name, Role: st.Role, Last: st.LastIndex, Commit: st.CommitIndex}
		if r.crashed[name] {
			ds.Role = "crashed"
		}
		in, err := s.Inspect()
		if err != nil {
			r.t.Errorf("inspect %s: %v", name, err)
		}
		ds.KV = demoKVs(in.KVs)
		if in.Snapshot != nil {
			ds.SnapIndex, ds.SnapKV = in.Snapshot.Index, demoKVs(in.Snapshot.KVs)
		}
		ds.WALTotal, ds.WALCommit = len(in.WAL), in.WALCommit
		for _, e := range in.WAL[max(0, len(in.WAL)-demoWALShown):] {
			ds.WAL = append(ds.WAL, demoWAL{Index: e.Index, Key: e.Key, Value: string(e.Value)})
		}
		b.Servers = append(b.Servers, ds)
	}
	for _, name := range r.clients {
		ck := r.clerks[name]
		h, m := ck.CacheStats()
		dc := demoClient{Name: name, Hits: h, Misses: m}
		for _, e := range ck.CacheContents() {
			dc.Cache = append(dc.Cache, demoKV{Key: e.Key, Value: string(e.Value), Version: e.Version})
		}
		b.Clients = append(b.Clients, dc)
	}
	for _, f := range r.failures {
		b.Cover = append(b.Cover, demoCover{Name: f, Done: r.covered[f]})
	}
	return b
}

func demoKVs(kvs []common.SnapshotKV) []demoKV {
	var out []demoKV
	for _, kv := range kvs {
		out = append(out, demoKV{Key: kv.Key, Value: string(kv.Value), Version: kv.Version})
	}
	return out
}

func viewText(v common.View) string {
	s := fmt.Sprintf("view %d: coordinator %s, backups %v", v.Num, v.Primary, v.Backups)
	if len(v.Joining) > 0 {
		s += fmt.Sprintf(", joining %v", v.Joining)
	}
	return s
}

// poll watches the cluster every millisecond and narrates what changed:
// views, promotions, checkpoints, snapshot installs, dropped log tails and
// cache drops; with detail on, also every append and commit.
func (r *demoRecorder) poll(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Millisecond):
		}
		r.pause.RLock()
		r.pollOnce()
		r.pause.RUnlock()
	}
}

func (r *demoRecorder) pollOnce() {
	if v := r.c.View(); v.Num != r.view {
		r.view = v.Num
		r.emit("view", "view mgr", viewText(v))
	}
	r.mu.Lock()
	detail := r.detail
	servers := make(map[string]*server.Server, len(r.servers))
	crashed := make(map[string]bool, len(r.crashed))
	for n, s := range r.servers {
		servers[n], crashed[n] = s, r.crashed[n]
	}
	r.mu.Unlock()

	for _, name := range demoServerNames {
		s := servers[name]
		if crashed[name] {
			delete(r.sigs, name)
			continue
		}
		st := s.Status()
		cur := demoSig{s: s, role: st.Role, last: st.LastIndex, commit: st.CommitIndex, logStart: st.LogStart}
		old, ok := r.sigs[name]
		r.sigs[name] = cur
		if !ok || old.s != s {
			continue // a server rebuilt from disk: nothing to compare with
		}
		r.narrate(name, old, cur, detail)
	}

	for _, name := range r.clients {
		now := make(map[string]bool)
		for _, e := range r.clerks[name].CacheContents() {
			now[e.Key] = true
		}
		for k := range r.caches[name] {
			if !now[k] && detail {
				r.emit("step", name, fmt.Sprintf("got Invalidate(%s) → dropped its cached copy, and acked", k))
			}
		}
		r.caches[name] = now
	}
}

func (r *demoRecorder) narrate(name string, old, cur demoSig, detail bool) {
	switch {
	case cur.role == "coordinator" && old.role != "coordinator":
		r.emit("step", name, "promoted to coordinator: collects the backups' logs (FetchLog), which fences the old coordinator, then waits 250 ms for old leases to run out before serving")
	case old.role == "coordinator" && cur.role != "coordinator":
		r.emit("step", name, "learned a newer view has another coordinator → steps down")
	case cur.role == "joining" && old.role != "joining":
		r.emit("step", name, "added as joining: it must catch up before it counts as a backup")
	}
	if cur.logStart > old.logStart {
		snap := cur.logStart - 1
		if cur.role == "joining" || old.last < snap {
			r.emit("ckpt", name, fmt.Sprintf("was missing entries the coordinator had already checkpointed away → installed the coordinator's snapshot (covers #1–#%d)", snap))
		} else {
			r.emit("ckpt", name, fmt.Sprintf("checkpoint: wrote a snapshot of its KV covering #1–#%d, then rewrote its WAL to keep only entries after #%d", snap, snap))
		}
	}
	if cur.last < old.last {
		r.emit("step", name, fmt.Sprintf("dropped %s from its log and WAL: entries it can't prove committed. The coordinator sends back any that did commit.", span(cur.last+1, old.last)))
	}
	if !detail {
		return
	}
	if cur.last > old.last && cur.last >= cur.logStart {
		if cur.role == "coordinator" {
			r.emit("step", name, fmt.Sprintf("appended %s to its log and WAL (fsynced) and sent it to the backups — not committed yet", span(max(old.last+1, cur.logStart), cur.last)))
		} else {
			r.emit("step", name, fmt.Sprintf("received %s in a Replicate, wrote it to its WAL (fsynced), acked to the coordinator", span(max(old.last+1, cur.logStart), cur.last)))
		}
	}
	if cur.commit > old.commit {
		if cur.role == "coordinator" {
			r.emit("step", name, fmt.Sprintf("every backup has #%d → committed, applied to its KV; now invalidates cached copies before replying", cur.commit))
		} else {
			r.emit("step", name, fmt.Sprintf("learned commit #%d from the coordinator's next message → applied to its KV", cur.commit))
		}
	}
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

func span(a, b uint64) string {
	if a == b {
		return fmt.Sprintf("#%d", a)
	}
	return fmt.Sprintf("#%d–#%d", a, b)
}

// TestDemo is the short demo; demo/run.sh replays it.
func TestDemo(t *testing.T) { runDemo(t, false) }

// TestDemoStudy is the long demo with every failure mode; demo/run.sh study.
func TestDemoStudy(t *testing.T) { runDemo(t, true) }

func runDemo(t *testing.T, full bool) {
	c := NewClusterWithOptions(t, 3, 2026, ClusterOptions{CheckpointEvery: demoCheckpointEvery})
	start := c.WaitView(func(v common.View) bool { return v.Primary != "" && len(v.Backups) == 2 }, 3*time.Second)

	r := &demoRecorder{
		t: t, c: c, start: time.Now(),
		covered: make(map[string]bool),
		servers: make(map[string]*server.Server),
		crashed: make(map[string]bool),
		clerks:  make(map[string]*client.Clerk),
		clients: []string{"planner", "worker-A", "worker-B"},
		sigs:    make(map[string]demoSig),
		caches:  make(map[string]map[string]bool),
		view:    start.Num,
	}
	r.failures = demoShortFailures
	if full {
		r.failures = demoAllFailures
	}
	for name, s := range c.Servers {
		r.servers[name] = s
	}
	for _, name := range r.clients {
		r.clerks[name] = c.Clerk(name)
	}
	planner, workerA, workerB := r.clerks["planner"], r.clerks["worker-A"], r.clerks["worker-B"]

	stopPoll := make(chan struct{})
	pollDone := make(chan struct{})
	go func() { defer close(pollDone); r.poll(stopPoll) }()
	defer func() { close(stopPoll); <-pollDone }()

	// acked holds the last acknowledged value and version of every key.
	acked := make(map[string]string)
	versions := make(map[string]uint64)
	var ackMu sync.Mutex
	put := func(key, value string) uint64 {
		ver, err := planner.Put(demoNS, key, []byte(value))
		if err != nil {
			t.Errorf("Put %s: %v", key, err)
			return 0
		}
		ackMu.Lock()
		defer ackMu.Unlock()
		if want := versions[key] + 1; ver != want {
			t.Errorf("Put %s returned version %d, want %d (applied more or less than once)", key, ver, want)
		}
		acked[key], versions[key] = value, ver
		return ver
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(3 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}

	// ── 1. A normal Put ──
	r.setPhase("Commit")
	r.emit("info", "cluster", "3 servers, all empty. "+viewText(start)+". Messages are slowed to 10 ms here so each step is visible.")
	c.Net.SetFaults(transport.Faults{MinDelay: demoHop, MaxDelay: demoHop})
	r.setDetail(true)
	r.emit("op", "planner", `Put laptop = "$2000" → sent to the coordinator`)
	ver := put("laptop", "$2000")
	r.emit("ok", "planner", fmt.Sprintf("got OK (version %d): only now does every backup hold the entry on disk", ver))
	time.Sleep(5 * demoHop) // the backups apply on the next heartbeat
	r.emit("info", "cluster", "The backups apply #1 just after the reply, from the next heartbeat. That is safe: only the coordinator answers clients.")

	// ── 2. A Put while the value is cached ──
	r.setPhase("Invalidation")
	if v, _, err := workerA.Get(demoNS, "laptop"); err != nil || string(v) != "$2000" {
		t.Fatalf("worker-A Get laptop: %q, %v", v, err)
	}
	r.emit("cache", "worker-A", "Get laptop → cache miss: fetched $2000 from the coordinator, which records worker-A as caching it")
	for i := 0; i < 100; i++ {
		workerA.Get(demoNS, "laptop")
	}
	h, _ := workerA.CacheStats()
	r.emit("cache", "worker-A", fmt.Sprintf("read laptop 100 more times → %d served from its local cache, no network", h))
	r.emit("op", "planner", `Put laptop = "$1800"`)
	ver = put("laptop", "$1800")
	r.emit("ok", "planner", fmt.Sprintf("got OK (version %d) only after worker-A dropped its cached $2000", ver))
	time.Sleep(5 * demoHop)
	r.setDetail(false)
	c.Net.SetFaults(transport.Faults{})
	if v, _, err := workerA.Get(demoNS, "laptop"); err != nil || string(v) != "$1800" {
		t.Errorf("worker-A read %q after the new value was acknowledged: %v", v, err)
	}
	r.emit("cache", "worker-A", "Get laptop → $1800 (cache miss: its old copy was invalidated, so it can't read $2000 again)")

	// ── 3. More entries: checkpoints ──
	r.setPhase("Checkpoint")
	for _, kv := range [][2]string{{"monitor", "$350"}, {"dock", "$180"}, {"keyboard", "$120"}, {"headset", "$90"}, {"travel", "$600"}} {
		put(kv[0], kv[1])
		r.emit("op", "planner", fmt.Sprintf("Put %s = %q → OK", kv[0], kv[1]))
	}
	time.Sleep(30 * time.Millisecond) // backups apply, and checkpoint, on the next heartbeat
	r.emit("info", "cluster", "A checkpoint keeps the WAL short, so restart time doesn't grow with every write ever made.")

	if full {
		// ── Failure: lost and duplicated messages ──
		r.startFailure("Lossy network")
		c.Net.SetFaults(transport.Faults{DropRequest: 0.2, DropReply: 0.3, Duplicate: 0.3})
		r.emit("kill", "nemesis", "the network now loses 20% of requests and 30% of replies, and delivers 30% of messages twice")
		for _, v := range []string{"$650", "$700", "$750", "$800"} {
			ver := put("travel", v)
			r.emit("op", "planner", fmt.Sprintf("Put travel = %q → version %d", v, ver))
		}
		c.Net.SetFaults(transport.Faults{})
		r.emit("info", "cluster", "Each version went up by exactly one: a retry reuses its Seq, and the duplicate table answers it with the original reply instead of applying it again.")
		r.cover("Lost and duplicated messages")
	}

	// ── Failure: the coordinator crashes mid-write ──
	r.startFailure("Coordinator crash")
	old := c.View().Primary
	c.Net.SetFaults(transport.Faults{MinDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond})
	r.emit("op", "planner", fmt.Sprintf(`Put headset = "$110" → sent to %s`, old))
	done := make(chan time.Duration, 1)
	go func() {
		t0 := time.Now()
		put("headset", "$110")
		done <- time.Since(t0)
	}()
	time.Sleep(15 * time.Millisecond) // the Put has reached the coordinator
	c.Kill(old)
	r.setCrashed(old, true)
	r.emit("kill", "nemesis", fmt.Sprintf("CRASH coordinator %s while that Put is in flight (its disk survives)", old))
	d := <-done
	c.Net.SetFaults(transport.Faults{})
	r.emit("ok", "planner", fmt.Sprintf("got OK (version %d) after %d ms: its retries, with the same Seq, reached the new coordinator %s; applied exactly once", versions["headset"], d.Milliseconds(), c.View().Primary))
	r.cover("Coordinator crashes")

	// ── Failure: the crashed server restarts ──
	r.startFailure("Restart")
	r.pause.Lock()
	s := c.Recover(old)
	r.replace(old, s)
	r.pause.Unlock()
	in, err := s.Inspect()
	if err != nil {
		t.Fatal(err)
	}
	st := s.Status()
	snapText := "no snapshot yet"
	if in.Snapshot != nil {
		snapText = fmt.Sprintf("loads its snapshot (#1–#%d)", in.WALBase)
	}
	r.emit("restart", "nemesis", fmt.Sprintf("RESTART %s: %s, replays its WAL (%s) → log up to #%d, committed up to #%d. Nothing in memory survived.", old, snapText, plural(len(in.WAL), "entry", "entries"), st.LastIndex, st.CommitIndex))
	c.Resume(old)
	c.WaitRejoined(old, 5*time.Second)
	r.emit("info", "cluster", fmt.Sprintf("%s caught up and is a backup again", old))
	r.cover("Crashed server restarts from disk")

	if full {
		// ── Failure: a backup crashes mid-write ──
		r.startFailure("Backup crash")
		v := c.View()
		b := v.Backups[len(v.Backups)-1]
		c.Kill(b)
		r.setCrashed(b, true)
		r.emit("kill", "nemesis", fmt.Sprintf("CRASH backup %s", b))
		r.emit("op", "planner", `Put keyboard = "$140"`)
		t0 := time.Now()
		put("keyboard", "$140")
		r.emit("ok", "planner", fmt.Sprintf("got OK after %d ms: the commit waited for %s until the view manager dropped it (no ping for 100 ms), then committed with the backups left", time.Since(t0).Milliseconds(), b))
		r.pause.Lock()
		s = c.Recover(b)
		r.replace(b, s)
		r.pause.Unlock()
		c.Resume(b)
		r.emit("restart", "nemesis", fmt.Sprintf("RESTART %s from its disk; it rejoins the same way", b))
		c.WaitRejoined(b, 5*time.Second)
		r.cover("Backup crashes mid-write")

		// ── Failure: a network partition cuts off the coordinator ──
		r.startFailure("Partition")
		p := c.View().Primary
		if _, _, err := workerB.StrongGet(demoNS, "dock"); err != nil { // worker-B learns the coordinator
			t.Fatalf("worker-B StrongGet: %v", err)
		}
		workerB.Timeout = 600 * time.Millisecond
		c.Net.Partition([]string{p, "worker-B"})
		r.emit("kill", "nemesis", fmt.Sprintf("PARTITION: %s and worker-B can reach only each other", p))
		errB := make(chan error, 1)
		go func() {
			_, err := workerB.Put(demoNS, "dock", []byte("$999"))
			errB <- err
		}()
		r.emit("op", "worker-B", fmt.Sprintf(`Put dock = "$999" → sent to %s`, p))
		waitFor("the cut-off coordinator to log worker-B's Put", func() bool {
			st := r.server(p).Status()
			return st.LastIndex > st.CommitIndex
		})
		st = r.server(p).Status()
		r.emit("step", p, fmt.Sprintf("logged worker-B's Put as #%d, but no backup can receive it → it can never commit", st.LastIndex))
		nv := c.WaitView(func(v common.View) bool { return v.Primary != p }, 3*time.Second)
		r.emit("op", "planner", `Put dock = "$200" (on the majority side)`)
		put("dock", "$200")
		r.emit("ok", "planner", fmt.Sprintf("got OK from the new coordinator %s", nv.Primary))
		if err := <-errB; err == nil {
			t.Errorf("worker-B's Put through the cut-off coordinator succeeded")
		}
		r.emit("ok", "worker-B", fmt.Sprintf(`Put dock = "$999" failed: %s could never commit it, so it was never acknowledged (no split brain)`, p))
		c.Net.Heal()
		r.emit("restart", "nemesis", "HEAL the partition")
		c.WaitRejoined(p, 5*time.Second)
		r.emit("info", "cluster", fmt.Sprintf("%s is a backup again; the $999 it logged is gone everywhere", p))
		r.cover("Network partition")

		// ── Failure: a client is cut off from the coordinator ──
		r.startFailure("Client cut off")
		if v, _, err := workerA.Get(demoNS, "laptop"); err != nil || string(v) != "$1800" {
			t.Fatalf("worker-A Get laptop: %q, %v", v, err)
		}
		waitFor("worker-A to cache laptop", func() bool { return len(workerA.CacheContents()) > 0 })
		r.emit("cache", "worker-A", "Get laptop → $1800, now cached")
		p = c.View().Primary
		c.Net.Cut("worker-A", p)
		r.emit("kill", "nemesis", fmt.Sprintf("CUT the link between worker-A and coordinator %s", p))
		r.emit("op", "planner", `Put laptop = "$1700"`)
		t0 = time.Now()
		put("laptop", "$1700")
		r.emit("ok", "planner", fmt.Sprintf("got OK after %d ms: worker-A never answered the invalidation, so after 100 ms the coordinator marked it disconnected and acknowledged anyway", time.Since(t0).Milliseconds()))
		waitFor("worker-A's cache lease to run out", func() bool { return len(workerA.CacheContents()) == 0 })
		r.emit("info", "worker-A", "its cache lease couldn't be renewed, so it stopped serving $1800 within 100 ms (bounded staleness)")
		c.Net.Heal()
		r.emit("restart", "nemesis", "HEAL the link")
		if v, _, err := workerA.Get(demoNS, "laptop"); err != nil || string(v) != "$1700" {
			t.Errorf("worker-A read %q after the link healed: %v", v, err)
		}
		r.emit("cache", "worker-A", "Get laptop → $1700 (its bumped epoch told it to clear its whole cache)")
		r.cover("Client cut off from the coordinator")

		// ── Failure: the view manager crashes ──
		r.startFailure("View manager crash")
		r.pause.Lock()
		c.KillVM()
		r.pause.Unlock()
		r.emit("kill", "nemesis", "CRASH the view manager")
		put("monitor", "$400")
		r.emit("ok", "planner", `Put monitor = "$400" → OK: reads and writes don't need the view manager, only failover does`)
		r.pause.Lock()
		c.RestartVM()
		r.pause.Unlock()
		r.emit("restart", "nemesis", fmt.Sprintf("RESTART the view manager from its saved view %d (a view number is never reused)", c.View().Num))
		r.cover("View manager crashes")

		// ── Failure: every server crashes at once ──
		r.startFailure("Full restart")
		for _, name := range demoServerNames {
			c.Kill(name)
			r.setCrashed(name, true)
		}
		r.emit("kill", "nemesis", "CRASH all three servers at the same time")
		time.Sleep(150 * time.Millisecond)
		r.pause.Lock()
		c.RecoverAll()
		for _, name := range demoServerNames {
			r.replace(name, c.Servers[name])
		}
		r.pause.Unlock()
		r.emit("restart", "nemesis", "RESTART all three, each from its own snapshot and WAL")
		for _, name := range demoServerNames {
			c.Resume(name)
		}
		var got []string
		for _, key := range []string{"laptop", "monitor", "dock", "keyboard", "headset", "travel"} {
			v, _, err := planner.StrongGet(demoNS, key)
			if err != nil || string(v) != acked[key] {
				t.Errorf("after the full restart %s = %q (%v), want %q", key, v, err, acked[key])
			}
			got = append(got, fmt.Sprintf("%s=%s", key, v))
		}
		r.emit("ok", "planner", "every acknowledged write survived: "+strings.Join(got, ", "))
		r.cover("Every server crashes at once")
	}

	r.setPhase("Done")
	members := c.WaitView(func(v common.View) bool { return len(v.Backups) == 2 }, 5*time.Second).Members()
	idx := c.CheckSameState(members, 3*time.Second) // fails the test on a mismatch
	c.CheckAppliedPrefix()
	r.emit("info", "cluster", fmt.Sprintf("all 3 servers hold identical state (same hash at #%d) and applied the same log in the same order", idx))

	if out := os.Getenv("AGENTMEM_DEMO_HTML"); out != "" && !t.Failed() {
		r.mu.Lock()
		data, err := json.Marshal(r.events) // escapes <, > and &, so safe inside <script>
		r.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		page := strings.Replace(demoTemplate, "/*EVENTS*/[]", string(data), 1)
		if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(out, []byte(page), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %s (%d events)", out, len(r.events))
	}
}
