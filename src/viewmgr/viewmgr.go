// Package viewmgr implements the view manager: it tracks server liveness
// through pings and moves to a new view when the coordinator or a backup
// stops pinging, or when a server joins or finishes catching up.
//
// Invariant: every backup of view v holds every write acknowledged up to and
// during v. It holds because a server becomes a backup in only two ways:
//
//   - it was a backup of the previous view, or
//   - it was joining, and the coordinator of the current view reported it
//     caught up. From that report on, the coordinator commits nothing the
//     joiner lacks (see server.CaughtUp), so it already behaves as a backup.
//
// So a promoted backup holds every acknowledged write. Joining servers are
// never promoted.
package viewmgr

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"agentmem/common"
)

var errDead = errors.New("view manager is dead")

type ViewManager struct {
	mu        sync.Mutex
	t         common.Timing
	view      common.View
	lastPing  map[string]time.Time
	lastIndex map[string]uint64
	history   []common.View
	dead      atomic.Bool
	dir       string // where the current view is saved; "" for in memory (storage.go)
}

// New creates an in-memory view manager whose first view has servers[0] as
// coordinator and the rest as backups. All servers start empty, so they
// agree.
func New(servers []string, t common.Timing) *ViewManager {
	vm, err := NewWithOptions(servers, t, Options{})
	if err != nil {
		panic(err) // unreachable without a Dir
	}
	return vm
}

// NewWithOptions is New with persistence. If opts.Dir holds a saved view
// (the view manager crashed and restarted), it continues from that view and
// servers is ignored; otherwise it starts at view 1 and saves it.
func NewWithOptions(servers []string, t common.Timing, opts Options) (*ViewManager, error) {
	vm := &ViewManager{
		t:         t,
		lastPing:  make(map[string]time.Time),
		lastIndex: make(map[string]uint64),
		dir:       opts.Dir,
	}
	saved, ok := false, false
	if vm.dir != "" {
		if err := os.MkdirAll(vm.dir, 0o755); err != nil {
			return nil, err
		}
		v, found, err := loadView(vm.dir)
		if err != nil {
			return nil, fmt.Errorf("viewmgr: %w", err)
		}
		if found {
			vm.view, saved, ok = v, true, true
		}
	}
	if !ok {
		if len(servers) == 0 {
			return nil, errors.New("viewmgr: need at least one server")
		}
		vm.view = common.View{Num: 1, Primary: servers[0], Backups: append([]string(nil), servers[1:]...)}
	}
	if vm.dir != "" && !saved {
		if err := saveView(vm.dir, vm.view); err != nil {
			return nil, fmt.Errorf("viewmgr: %w", err)
		}
	}
	vm.history = []common.View{vm.view.Clone()}
	now := time.Now()
	for _, s := range append(vm.view.Members(), vm.view.Joining...) {
		vm.lastPing[s] = now // grace period before the first ping
	}
	return vm, nil
}

// Start runs the failure detector in the background.
func (vm *ViewManager) Start() {
	go func() {
		for !vm.dead.Load() {
			vm.tick()
			time.Sleep(vm.t.PingInterval)
		}
	}()
}

// Kill simulates a crash-stop. It takes the lock, so once it returns no
// handler is midway through a view change; every handler rechecks dead after
// locking, so a killed view manager never saves another view.
func (vm *ViewManager) Kill() {
	vm.dead.Store(true)
	vm.mu.Lock() // waits for any handler midway through a view change
	defer vm.mu.Unlock()
}

// Ping records that a server is alive and returns the current view. A ping
// from the current coordinator may report joining servers as caught up,
// which makes them backups.
func (vm *ViewManager) Ping(args *common.PingArgs, reply *common.PingReply) error {
	if vm.dead.Load() {
		return errDead
	}
	vm.mu.Lock()
	defer vm.mu.Unlock()
	if vm.dead.Load() {
		return errDead // killed while we waited for the lock
	}
	vm.lastPing[args.Server] = time.Now()
	vm.lastIndex[args.Server] = args.LastIndex
	if args.Server == vm.view.Primary && args.ViewNum == vm.view.Num && len(args.CaughtUp) > 0 {
		vm.promoteJoinersLocked(args.CaughtUp)
	}
	reply.View = vm.view.Clone()
	return nil
}

// GetView returns the current view; clients use it to find the coordinator.
func (vm *ViewManager) GetView(args *common.GetViewArgs, reply *common.GetViewReply) error {
	if vm.dead.Load() {
		return errDead
	}
	vm.mu.Lock()
	defer vm.mu.Unlock()
	reply.View = vm.view.Clone()
	return nil
}

// CurrentView is for tests and the live status view.
func (vm *ViewManager) CurrentView() common.View {
	vm.mu.Lock()
	defer vm.mu.Unlock()
	return vm.view.Clone()
}

// History returns every view so far, oldest first.
func (vm *ViewManager) History() []common.View {
	vm.mu.Lock()
	defer vm.mu.Unlock()
	out := make([]common.View, len(vm.history))
	for i, v := range vm.history {
		out[i] = v.Clone()
	}
	return out
}

// setViewLocked makes the next view current, saving it to disk first so a
// restart can never forget a view someone has seen.
func (vm *ViewManager) setViewLocked(primary string, backups, joining []string) {
	v := common.View{Num: vm.view.Num + 1, Primary: primary, Backups: backups, Joining: joining}
	if vm.dir != "" {
		if err := saveView(vm.dir, v); err != nil {
			// A disk error is outside our failure model.
			panic(fmt.Sprintf("viewmgr: save view %d: %v", v.Num, err))
		}
	}
	vm.view = v
	vm.history = append(vm.history, vm.view.Clone())
}

// promoteJoinersLocked moves the reported joining servers into Backups.
func (vm *ViewManager) promoteJoinersLocked(caughtUp []string) {
	ready := make(map[string]bool, len(caughtUp))
	for _, s := range caughtUp {
		ready[s] = true
	}
	backups := append([]string(nil), vm.view.Backups...)
	var joining []string
	for _, j := range vm.view.Joining {
		if ready[j] {
			backups = append(backups, j)
		} else {
			joining = append(joining, j)
		}
	}
	if len(backups) != len(vm.view.Backups) {
		vm.setViewLocked(vm.view.Primary, backups, joining)
	}
}

func (vm *ViewManager) tick() {
	vm.mu.Lock()
	defer vm.mu.Unlock()
	if vm.dead.Load() {
		return
	}
	now := time.Now()
	alive := func(s string) bool { return now.Sub(vm.lastPing[s]) <= vm.t.DeadTimeout }
	filter := func(names []string) []string {
		var out []string
		for _, s := range names {
			if alive(s) {
				out = append(out, s)
			}
		}
		return out
	}

	primary := vm.view.Primary
	backups := filter(vm.view.Backups)
	joining := filter(vm.view.Joining)
	changed := len(backups) != len(vm.view.Backups) || len(joining) != len(vm.view.Joining)

	if !alive(primary) {
		if len(backups) == 0 {
			return // nobody holds the data; stay in this view until the coordinator returns
		}
		// Promote the live backup with the longest log, which saves the
		// new coordinator from fetching a long suffix during activation.
		best := 0
		for i, b := range backups {
			if vm.lastIndex[b] > vm.lastIndex[backups[best]] {
				best = i
			}
		}
		primary = backups[best]
		backups = append(backups[:best:best], backups[best+1:]...)
		changed = true
	}

	// A live server outside the view (new, restarted, or back from a
	// partition) joins. It must catch up before it can become a backup.
	view := common.View{Primary: primary, Backups: backups, Joining: joining}
	for s := range vm.lastPing {
		if alive(s) && !view.Has(s) {
			joining = append(joining, s)
			view.Joining = joining
			changed = true
		}
	}

	if changed {
		vm.setViewLocked(primary, backups, joining)
	}
}
