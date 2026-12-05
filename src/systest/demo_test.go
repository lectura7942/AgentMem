package systest

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
	"agentmem/server"
)

// === Demo: a multi-agent research run with failures ===
//
// A planner, two workers and a critic answer "which laptop should I buy?"
// through AgentMem while the coordinator crashes and later restarts:
//
//  1. The planner posts a budget and three tasks.
//  2. Both workers race to claim every task with CAS (property 7).
//  3. The workers read the budget from their caches.
//  4. The coordinator is killed while the workers append findings; their
//     retries cross the failover (properties 1, 8, 9, 11).
//  5. The planner lowers the budget; the workers' cached copies are
//     invalidated before the write is acknowledged (properties 4, 6).
//  6. The old coordinator restarts from disk and rejoins (properties 3, 10).
//  7. The critic checks every finding is there exactly once.
//
// It is a normal test with assertions. When AGENTMEM_DEMO_HTML names a file,
// it also writes a page that replays the run (see demo/run.sh).

//go:embed demo_template.html
var demoTemplate string

type demoServer struct {
	Name   string `json:"name"`
	Role   string `json:"role"` // coordinator, backup, joining, idle, crashed
	Ready  bool   `json:"ready"`
	Last   uint64 `json:"last"`
	Commit uint64 `json:"commit"`
}

type demoWorker struct {
	Name     string `json:"name"`
	Hits     uint64 `json:"hits"`
	Misses   uint64 `json:"misses"`
	Findings int    `json:"findings"`
}

type demoCheck struct {
	Name string `json:"name"`
	OK   bool   `json:"ok"`
}

// demoBoard is everything the page shows, copied into every event so the
// page only has to draw the board of the event it is on.
type demoBoard struct {
	View       common.View       `json:"view"`
	Servers    []demoServer      `json:"servers"`
	Tasks      map[string]string `json:"tasks"`
	Budget     string            `json:"budget"`
	Workers    []demoWorker      `json:"workers"`
	FailoverMs int64             `json:"failoverMs"`
	Checks     []demoCheck       `json:"checks"`
}

type demoEvent struct {
	T     int64     `json:"t"`     // ms since the start of the run
	Phase string    `json:"phase"` // the step of the story this belongs to
	Kind  string    `json:"kind"`  // op, cas, cache, kill, view, restart, check, info
	Actor string    `json:"actor"`
	Text  string    `json:"text"`
	Board demoBoard `json:"board"`
}

// demoRecorder records events with a copy of the board at that moment.
type demoRecorder struct {
	t       *testing.T
	start   time.Time
	mu      sync.Mutex
	phase   string
	board   demoBoard
	servers map[string]*server.Server
	crashed map[string]bool
	clerks  map[string]*client.Clerk
	found   map[string]int
	events  []demoEvent
}

func (r *demoRecorder) setPhase(p string) {
	r.mu.Lock()
	r.phase = p
	r.mu.Unlock()
	r.t.Logf("── %s ──", p)
}

// emit records an event; change, if non-nil, updates the board first.
func (r *demoRecorder) emit(kind, actor, text string, change func(b *demoBoard)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if change != nil {
		change(&r.board)
	}
	b := r.board
	b.Servers = nil
	for _, name := range []string{"s1", "s2", "s3"} {
		st := r.servers[name].Status()
		role := st.Role
		if r.crashed[name] {
			role = "crashed"
		}
		b.Servers = append(b.Servers, demoServer{Name: name, Role: role, Ready: st.Ready, Last: st.LastIndex, Commit: st.CommitIndex})
	}
	b.Workers = nil
	for _, name := range []string{"worker-A", "worker-B"} {
		h, m := r.clerks[name].CacheStats()
		b.Workers = append(b.Workers, demoWorker{Name: name, Hits: h, Misses: m, Findings: r.found[name]})
	}
	b.Tasks = make(map[string]string, len(r.board.Tasks))
	for k, v := range r.board.Tasks {
		b.Tasks[k] = v
	}
	b.Checks = append([]demoCheck(nil), r.board.Checks...)
	b.View = r.board.View.Clone()
	ev := demoEvent{T: time.Since(r.start).Milliseconds(), Phase: r.phase, Kind: kind, Actor: actor, Text: text, Board: b}
	r.events = append(r.events, ev)
	r.t.Logf("[%5dms] %-9s %s", ev.T, actor, text)
}

func (r *demoRecorder) check(name string, ok bool) {
	r.emit("check", "check", name, func(b *demoBoard) { b.Checks = append(b.Checks, demoCheck{name, ok}) })
	if !ok {
		r.t.Errorf("demo check failed: %s", name)
	}
}

func viewText(v common.View) string {
	s := fmt.Sprintf("view %d: coordinator %s, backups %v", v.Num, v.Primary, v.Backups)
	if len(v.Joining) > 0 {
		s += fmt.Sprintf(", joining %v", v.Joining)
	}
	return s
}

var laptopNotes = []string{
	"MacBook Pro M4: 18 h battery, $1,999",
	"ThinkPad X1: great keyboard, $1,749",
	"Dell XPS 15: RTX 4060, $1,899",
	"Framework 16: repairable, $1,599",
	"ASUS ROG 14: RTX 4070, $1,699",
	"MacBook Air M3: fanless, $1,299",
}

func TestDemo(t *testing.T) {
	c := NewCluster(t, 3, 2026)
	c.WaitServing(2 * time.Second)

	r := &demoRecorder{
		t: t, start: time.Now(),
		servers: make(map[string]*server.Server),
		crashed: make(map[string]bool),
		clerks:  make(map[string]*client.Clerk),
		found:   make(map[string]int),
		board:   demoBoard{Tasks: make(map[string]string), View: c.View()},
	}
	for name, s := range c.Servers {
		r.servers[name] = s
	}
	planner, critic := c.Clerk("planner"), c.Clerk("critic")
	workers := []*client.Clerk{c.Clerk("worker-A"), c.Clerk("worker-B")}
	for _, w := range workers {
		r.clerks[w.ID()] = w
	}

	// Record every view the view manager announces.
	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		last := c.View().Num
		for {
			select {
			case <-stopWatch:
				return
			case <-time.After(time.Millisecond):
			}
			if v := c.View(); v.Num != last {
				last = v.Num
				r.emit("view", "view mgr", viewText(v), func(b *demoBoard) { b.View = v })
			}
		}
	}()
	defer func() { close(stopWatch); <-watchDone }()

	// 1. Setup.
	r.setPhase("1. The planner posts the budget and the tasks")
	r.emit("info", "cluster", "3 servers up — "+viewText(c.View()), nil)
	if _, err := planner.Put("notes", "budget", []byte("$2000")); err != nil {
		t.Fatalf("Put budget: %v", err)
	}
	r.emit("op", "planner", `Put notes/budget = "$2000"`, func(b *demoBoard) { b.Budget = "$2000" })
	tasks := []string{"t1", "t2", "t3"}
	taskText := map[string]string{"t1": "compare GPUs", "t2": "compare battery life", "t3": "check prices"}
	for _, task := range tasks {
		if _, err := planner.Put("tasks", task, []byte("open")); err != nil {
			t.Fatalf("Put %s: %v", task, err)
		}
		r.emit("op", "planner", fmt.Sprintf("Put tasks/%s = open  (%s)", task, taskText[task]),
			func(b *demoBoard) { b.Tasks[task] = "open" })
	}

	// 2. CAS race: both workers try to claim every task from version 1.
	r.setPhase("2. Both workers race to claim each task with CAS")
	for _, task := range tasks {
		var wg sync.WaitGroup
		won := make([]bool, len(workers))
		for i, w := range workers {
			wg.Add(1)
			go func(i int, w *client.Clerk) {
				defer wg.Done()
				ok, _, err := w.CAS("tasks", task, 1, []byte("claimed by "+w.ID()))
				if err != nil {
					t.Errorf("%s CAS %s: %v", w.ID(), task, err)
				}
				won[i] = ok
			}(i, w)
		}
		wg.Wait()
		winners := 0
		for i, w := range workers {
			if won[i] {
				winners++
				r.emit("cas", w.ID(), fmt.Sprintf("CAS tasks/%s (expect v1) → WON the claim", task),
					func(b *demoBoard) { b.Tasks[task] = w.ID() })
			} else {
				r.emit("cas", w.ID(), fmt.Sprintf("CAS tasks/%s (expect v1) → lost: already claimed", task), nil)
			}
		}
		r.check(fmt.Sprintf("exactly one worker claimed %s", task), winners == 1)
	}

	// 3. Cached reads.
	r.setPhase("3. Workers read the budget from their local caches")
	for _, w := range workers {
		for i := 0; i < 200; i++ {
			if v, _, err := w.Get("notes", "budget"); err != nil || string(v) != "$2000" {
				t.Fatalf("%s Get budget: %q, %v", w.ID(), v, err)
			}
		}
		h, m := w.CacheStats()
		r.emit("cache", w.ID(), fmt.Sprintf("read notes/budget 200× → %d from local cache, %d from the coordinator", h, m), nil)
	}

	// 4. Kill the coordinator while the workers append findings.
	r.setPhase("4. The coordinator crashes while workers write findings")
	var stop atomic.Bool
	acked := make(map[string][]string)
	var ackMu sync.Mutex
	var killAt atomic.Int64 // ns since start; 0 until the kill
	// worker-A signals just before its 4th Append, and the crash follows, so
	// that Append is in flight when the coordinator dies.
	inFlight := make(chan struct{})
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(w *client.Clerk) {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				item := fmt.Sprintf("%s #%d: %s", strings.TrimPrefix(w.ID(), "worker-"), i+1, laptopNotes[i%len(laptopNotes)])
				if w.ID() == "worker-A" && i == 3 {
					close(inFlight)
				}
				started := time.Since(r.start).Nanoseconds()
				idx, err := w.Append("findings", w.ID(), []byte(item))
				if err != nil {
					t.Errorf("%s Append: %v", w.ID(), err)
					return
				}
				ackMu.Lock()
				acked[w.ID()] = append(acked[w.ID()], item)
				ackMu.Unlock()
				done := time.Since(r.start).Nanoseconds()
				text := fmt.Sprintf("Append findings → item %d  “%s”", idx, item)
				k := killAt.Load()
				// An Append that was sent before the crash and answered more
				// than DeadTimeout later waited out the failover: the old
				// coordinator cannot have answered it.
				crossed := k != 0 && started < k && done-k > int64(100*time.Millisecond)
				if crossed {
					text += "  ⟲ was in flight at the crash; retried across failover, applied once"
				}
				r.emit("op", w.ID(), text, func(b *demoBoard) {
					r.found[w.ID()]++
					// The window ends at the first write the new coordinator
					// acknowledged: one started after the crash, or one that
					// crossed it.
					if k != 0 && (started > k || crossed) && b.FailoverMs == 0 {
						b.FailoverMs = (done - k) / 1e6
					}
				})
				time.Sleep(40 * time.Millisecond)
			}
		}(w)
	}
	<-inFlight
	time.Sleep(2 * time.Millisecond) // the Append's request is on its way
	before := c.View()
	old := before.Primary
	c.Kill(old)
	killAt.Store(time.Since(r.start).Nanoseconds())
	r.emit("kill", "nemesis", fmt.Sprintf("CRASH coordinator %s (kill: its disk survives)", old),
		func(b *demoBoard) { r.crashed[old] = true })
	nv := c.WaitView(func(v common.View) bool { return v.Num > before.Num && v.Primary != old }, 3*time.Second)
	// Keep appending until writes have resumed for a while.
	for deadline := time.Now().Add(3 * time.Second); ; {
		r.mu.Lock()
		f := r.board.FailoverMs
		r.mu.Unlock()
		if f != 0 {
			break
		}
		if time.Now().After(deadline) {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("property 11: no write succeeded within 3 s of the crash")
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.mu.Lock()
	failover := r.board.FailoverMs
	r.mu.Unlock()
	r.emit("info", "cluster", fmt.Sprintf("writes resumed %d ms after the crash on new coordinator %s (bound: DeadTimeout + PromotionWait = 350 ms + one round)", failover, nv.Primary), nil)
	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	// 5. Invalidation: workers cache the budget again in the new view, then
	// the planner changes it.
	r.setPhase("5. The planner lowers the budget; cached copies are invalidated")
	for _, w := range workers {
		_, m0 := w.CacheStats()
		v, _, err := w.Get("notes", "budget")
		if err != nil {
			t.Fatalf("%s Get budget: %v", w.ID(), err)
		}
		_, m1 := w.CacheStats()
		src := "cache hit"
		if m1 > m0 {
			src = "cache miss: the pre-crash copy is not trusted in the new view, fetched again"
		}
		r.emit("cache", w.ID(), fmt.Sprintf("Get notes/budget = %s  (%s)", v, src), nil)
		for i := 0; i < 50; i++ {
			w.Get("notes", "budget")
		}
	}
	if _, err := planner.Put("notes", "budget", []byte("$1500")); err != nil {
		t.Fatalf("Put new budget: %v", err)
	}
	r.emit("op", "planner", `Put notes/budget = "$1500" — acknowledged only after both workers' cached copies were invalidated`,
		func(b *demoBoard) { b.Budget = "$1500" })
	allFresh := true
	for _, w := range workers {
		_, m0 := w.CacheStats()
		v, _, err := w.Get("notes", "budget")
		_, m1 := w.CacheStats()
		if err != nil || string(v) != "$1500" {
			allFresh = false
		}
		how := "cache hit"
		if m1 > m0 {
			how = "cache miss: its copy was invalidated"
		}
		r.emit("cache", w.ID(), fmt.Sprintf("Get notes/budget = %s  (%s)", v, how), nil)
	}
	r.check("no worker read the old budget after the new one was acknowledged", allFresh)

	// 6. The old coordinator restarts from its disk and rejoins.
	r.setPhase("6. The crashed server restarts from disk and rejoins")
	s := c.Restart(old)
	r.emit("restart", "nemesis", fmt.Sprintf("RESTART %s: recovers its log from its WAL, then rejoins as joining", old), func(b *demoBoard) {
		r.servers[old] = s
		delete(r.crashed, old)
	})
	rv := c.WaitRejoined(old, 5*time.Second)
	r.emit("info", "cluster", fmt.Sprintf("%s caught up and is a backup again — %s", old, viewText(rv)), func(b *demoBoard) { b.View = rv })

	// 7. The critic checks the findings, the planner writes the answer.
	r.setPhase("7. The critic checks every finding; the planner answers")
	kvs, err := critic.Scan("findings", "")
	if err != nil {
		t.Fatalf("Scan findings: %v", err)
	}
	got := make(map[string][]string)
	total := 0
	for _, kv := range kvs {
		for _, it := range kv.Items {
			got[kv.Key] = append(got[kv.Key], string(it))
			total++
		}
	}
	r.emit("op", "critic", fmt.Sprintf("Scan findings → %d items across %d lists", total, len(kvs)), nil)
	ackMu.Lock()
	names := make([]string, 0, len(acked))
	for n := range acked {
		names = append(names, n)
	}
	sort.Strings(names)
	exact := true
	for _, n := range names {
		if !reflect.DeepEqual(got[n], acked[n]) {
			exact = false
			t.Logf("%s: stored %v, acknowledged %v", n, got[n], acked[n])
		}
	}
	ackMu.Unlock()
	r.check("every acknowledged finding is stored exactly once, in order (none lost, none duplicated)", exact)

	if _, err := planner.Put("final", "answer", []byte("MacBook Air M3 — fits the $1500 budget")); err != nil {
		t.Fatalf("Put answer: %v", err)
	}
	r.emit("op", "planner", `Put final/answer = "MacBook Air M3 — fits the $1500 budget"`, nil)

	idx := c.CheckSameState(rv.Members(), 3*time.Second) // fails the test on a mismatch
	r.check(fmt.Sprintf("all 3 servers hold identical state (same hash at log index %d)", idx), true)
	c.CheckAppliedPrefix() // fails the test on a mismatch
	r.check("every server applied the same log in the same order", true)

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
