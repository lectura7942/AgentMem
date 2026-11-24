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
}

// New creates a view manager whose first view has servers[0] as coordinator
// and the rest as backups. All servers start empty, so they agree.
func New(servers []string, t common.Timing) *ViewManager {
	if len(servers) == 0 {
		panic("viewmgr: need at least one server")
	}
	vm := &ViewManager{
		t:         t,
		lastPing:  make(map[string]time.Time),
		lastIndex: make(map[string]uint64),
	}
	vm.view = common.View{Num: 1, Primary: servers[0], Backups: append([]string(nil), servers[1:]...)}
	vm.history = []common.View{vm.view.Clone()}
	now := time.Now()
	for _, s := range servers {
		vm.lastPing[s] = now // grace period before the first ping
	}
	return vm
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

func (vm *ViewManager) Kill() { vm.dead.Store(true) }

// Ping records that a server is alive and returns the current view. A ping
// from the current coordinator may report joining servers as caught up,
// which makes them backups.
func (vm *ViewManager) Ping(args *common.PingArgs, reply *common.PingReply) error {
	if vm.dead.Load() {
		return errDead
	}
	vm.mu.Lock()
	defer vm.mu.Unlock()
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

func (vm *ViewManager) setViewLocked(primary string, backups, joining []string) {
	vm.view = common.View{Num: vm.view.Num + 1, Primary: primary, Backups: backups, Joining: joining}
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
