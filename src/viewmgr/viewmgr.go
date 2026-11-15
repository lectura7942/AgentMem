// Package viewmgr implements the view manager: it tracks server liveness
// through pings and moves to a new view when the coordinator or a backup
// stops pinging.
//
// Invariant: a server is in view v+1 only if it was in view v. So the new
// coordinator was a backup of the old view and already holds every
// acknowledged write (writes are acknowledged only after all backups have
// them). Adding a new or restarted server needs state transfer (Sprint 2).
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

// Ping records that a server is alive and returns the current view.
func (vm *ViewManager) Ping(args *common.PingArgs, reply *common.PingReply) error {
	if vm.dead.Load() {
		return errDead
	}
	vm.mu.Lock()
	defer vm.mu.Unlock()
	vm.lastPing[args.Server] = time.Now()
	vm.lastIndex[args.Server] = args.LastIndex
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

func (vm *ViewManager) tick() {
	vm.mu.Lock()
	defer vm.mu.Unlock()
	now := time.Now()
	alive := func(s string) bool { return now.Sub(vm.lastPing[s]) <= vm.t.DeadTimeout }

	var live []string
	for _, b := range vm.view.Backups {
		if alive(b) {
			live = append(live, b)
		}
	}

	primary := vm.view.Primary
	if !alive(primary) {
		if len(live) == 0 {
			return // nobody holds the data; stay in this view until the coordinator returns
		}
		// Promote the live backup with the longest log, which saves the
		// new coordinator from fetching a long suffix during activation.
		best := 0
		for i, b := range live {
			if vm.lastIndex[b] > vm.lastIndex[live[best]] {
				best = i
			}
		}
		primary = live[best]
		live = append(live[:best:best], live[best+1:]...)
	} else if len(live) == len(vm.view.Backups) {
		return // nothing changed
	}

	vm.view = common.View{Num: vm.view.Num + 1, Primary: primary, Backups: live}
	vm.history = append(vm.history, vm.view.Clone())
}
