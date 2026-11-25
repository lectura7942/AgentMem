// Package systest runs whole AgentMem clusters (view manager, servers,
// clients) on the fault-injecting network and checks specification
// properties.
package systest

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
	"agentmem/server"
	"agentmem/transport"
	"agentmem/viewmgr"
)

const vmName = "vm"

type Cluster struct {
	t       testing.TB // *testing.T for tests, *testing.B for benchmarks
	Net     *transport.Network
	Timing  common.Timing
	VM      *viewmgr.ViewManager
	Names   []string
	Servers map[string]*server.Server
	// Dirs holds each server's data directory (its WAL and snapshot). It
	// outlives the server, so Restart can recover from it.
	Dirs map[string]string
	// CheckpointEvery is passed to every server (0: no checkpoints).
	CheckpointEvery uint64
	// NoSync turns off fsync on every server (benchmarks only).
	NoSync bool
	// VMDir holds the view manager's saved view, so RestartVM can recover it.
	VMDir string

	mu     sync.Mutex
	clerks []*client.Clerk // closed on Shutdown
}

// NewCluster starts a view manager and n servers ("s1".."sn"); s1 is the
// first coordinator. Everything is killed when the test ends.
func NewCluster(t testing.TB, n int, seed int64) *Cluster {
	t.Helper()
	return NewClusterWithTiming(t, n, seed, common.DefaultTiming())
}

// NewClusterWithTiming is NewCluster with custom timeouts.
func NewClusterWithTiming(t testing.TB, n int, seed int64, timing common.Timing) *Cluster {
	t.Helper()
	return NewClusterWithOptions(t, n, seed, ClusterOptions{Timing: timing})
}

// ClusterOptions configure NewClusterWithOptions.
type ClusterOptions struct {
	Timing common.Timing // zero value: common.DefaultTiming()
	// CheckpointEvery makes every server checkpoint and drop its covered log
	// entries after this many applied entries. 0 (the default) keeps the
	// whole log, which tests that inspect a full log rely on.
	CheckpointEvery uint64
	// NoSync makes every server skip fsync. Entries still reach the OS, which
	// survives the in-process crashes tests use, but this is for benchmarks
	// that want to see costs fsync would otherwise hide.
	NoSync bool
}

// NewClusterWithOptions is NewCluster with custom timeouts and checkpoints.
func NewClusterWithOptions(t testing.TB, n int, seed int64, opts ClusterOptions) *Cluster {
	t.Helper()
	timing := opts.Timing
	if timing == (common.Timing{}) {
		timing = common.DefaultTiming()
	}
	if err := timing.Check(); err != nil {
		t.Fatalf("unsafe cluster timing: %v", err)
	}
	c := &Cluster{
		t:               t,
		Net:             transport.NewNetwork(seed),
		Timing:          timing,
		Servers:         make(map[string]*server.Server),
		Dirs:            make(map[string]string),
		CheckpointEvery: opts.CheckpointEvery,
		NoSync:          opts.NoSync,
	}
	c.Net.SetTimeout(50 * time.Millisecond)
	for i := 1; i <= n; i++ {
		c.Names = append(c.Names, fmt.Sprintf("s%d", i))
	}
	c.VMDir = t.TempDir()
	c.VM = c.newVM()
	for _, name := range c.Names {
		// Registered before t.Cleanup(c.Shutdown), so (cleanups run last
		// first) the directory is removed only after every server is killed.
		c.Dirs[name] = t.TempDir()
		c.Servers[name] = c.newServer(name)
	}
	c.VM.Start()
	for _, s := range c.Servers {
		s.Start()
	}
	t.Cleanup(c.Shutdown)
	return c
}

func (c *Cluster) Shutdown() {
	c.mu.Lock()
	for _, ck := range c.clerks {
		ck.Close()
	}
	c.mu.Unlock()
	c.VM.Kill()
	for _, s := range c.Servers {
		s.Kill()
	}
}

// Clerk returns a client with the given ID and the cluster's cache timing,
// registered on the network so the coordinator can call Invalidate on it.
func (c *Cluster) Clerk(id string) *client.Clerk {
	ck := client.New(c.Net.Endpoint(id), vmName, id)
	ck.CacheLease, ck.KeepAliveInterval = c.Timing.CacheLease, c.Timing.KeepAliveInterval
	c.Net.AddNode(id, ck)
	c.mu.Lock()
	c.clerks = append(c.clerks, ck)
	c.mu.Unlock()
	return ck
}

// newVM builds the view manager on its data directory, recovering a saved
// view if there is one, and registers it on the network.
func (c *Cluster) newVM() *viewmgr.ViewManager {
	c.t.Helper()
	vm, err := viewmgr.NewWithOptions(c.Names, c.Timing, viewmgr.Options{Dir: c.VMDir})
	if err != nil {
		c.t.Fatalf("start view manager: %v", err)
	}
	c.Net.AddNode(vmName, vm)
	return vm
}

// KillVM crash-stops the view manager. Its saved view stays on disk.
func (c *Cluster) KillVM() {
	c.Net.SetEnabled(vmName, false)
	c.VM.Kill()
}

// RestartVM brings the view manager back from its saved view.
func (c *Cluster) RestartVM() {
	c.t.Helper()
	c.VM = c.newVM()
	c.Net.SetEnabled(vmName, true)
	c.VM.Start()
}

// newServer builds server name on its data directory, recovering whatever
// its WAL holds, and registers it on the network (replacing any earlier one).
func (c *Cluster) newServer(name string) *server.Server {
	c.t.Helper()
	s, err := server.NewWithOptions(name, vmName, c.Net.Endpoint(name), c.Timing, server.Options{Dir: c.Dirs[name], CheckpointEvery: c.CheckpointEvery, NoSync: c.NoSync})
	if err != nil {
		c.t.Fatalf("start %s: %v", name, err)
	}
	c.Net.AddNode(name, s)
	return s
}

// Kill crash-stops a server. Its disk (data directory) stays intact.
func (c *Cluster) Kill(name string) {
	c.Net.SetEnabled(name, false)
	c.Servers[name].Kill()
}

// Restart brings a killed server back as a new process on the same disk: it
// recovers its log from the WAL and reconnects. The view manager then adds
// it as joining, and it becomes a backup once the coordinator has caught it
// up (WaitRejoined).
func (c *Cluster) Restart(name string) *server.Server {
	c.t.Helper()
	s := c.Recover(name)
	c.Resume(name)
	return s
}

// Recover rebuilds a killed server from its disk without starting it, so a
// test can inspect exactly what its WAL held. Resume starts it.
//
// It first waits until the view manager has dropped the server from the
// view. A coordinator that came back into its old view would have lost the
// table of which clients cache which keys, and so could acknowledge writes
// without invalidating them; it must rejoin as a new member instead.
func (c *Cluster) Recover(name string) *server.Server {
	c.t.Helper()
	c.WaitView(func(v common.View) bool { return !v.Has(name) }, 2*time.Second)
	s := c.newServer(name)
	c.Servers[name] = s
	return s
}

// RecoverAll rebuilds every killed server from its disk, after all of them
// crashed (property 1b). Unlike Recover it does not wait for the view
// manager to drop them: with no live server left it keeps the last view, so
// the servers return into it, the old coordinator included. Resume starts
// each one.
func (c *Cluster) RecoverAll() {
	c.t.Helper()
	for _, name := range c.Names {
		c.Servers[name] = c.newServer(name)
	}
}

// Resume reconnects and starts a server returned by Recover.
func (c *Cluster) Resume(name string) {
	c.Net.SetEnabled(name, true)
	c.Servers[name].Start()
}

// WaitRejoined waits until name is a backup again.
func (c *Cluster) WaitRejoined(name string, timeout time.Duration) common.View {
	c.t.Helper()
	return c.WaitView(func(v common.View) bool { return v.IsBackup(name) }, timeout)
}

func (c *Cluster) View() common.View { return c.VM.CurrentView() }

// WaitView waits until the view manager's view satisfies pred.
func (c *Cluster) WaitView(pred func(common.View) bool, timeout time.Duration) common.View {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if v := c.View(); pred(v) {
			return v
		}
		time.Sleep(2 * time.Millisecond)
	}
	c.t.Fatalf("view condition not met within %v; view is %+v", timeout, c.View())
	return common.View{}
}

// WaitServing waits until the current coordinator answers a write.
func (c *Cluster) WaitServing(timeout time.Duration) {
	c.t.Helper()
	ck := c.Clerk("waiter")
	ck.Timeout = timeout
	if _, err := ck.Put("_", "ping", []byte("x")); err != nil {
		c.t.Fatalf("cluster not serving: %v", err)
	}
}

// CheckSameState checks property 10 for the named servers: once they have
// applied up to the same log index, their state hashes must be equal. It
// waits (with no writes in flight) for their applied indexes to meet, then
// compares hashes once; a mismatch at the same index is a real failure.
func (c *Cluster) CheckSameState(names []string, timeout time.Duration) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		idx := make(map[string]uint64)
		hash := make(map[string][32]byte)
		same := true
		for _, n := range names {
			idx[n], hash[n] = c.Servers[n].StateHash()
			if idx[n] != idx[names[0]] {
				same = false
			}
		}
		if same {
			for _, n := range names[1:] {
				if hash[n] != hash[names[0]] {
					c.t.Fatalf("property 10 violated: %s and %s both applied up to %d but their states differ",
						names[0], n, idx[n])
				}
			}
			return idx[names[0]]
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("servers never reached the same applied index: %v", idx)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// CheckAppliedPrefix checks property 3 (single order): for any two servers,
// one's applied log is a prefix of the other's.
func (c *Cluster) CheckAppliedPrefix() {
	c.t.Helper()
	logs := make(map[string][]common.Entry)
	for name, s := range c.Servers {
		logs[name] = s.AppliedEntries()
	}
	// A server that installed a snapshot starts its applied log after the
	// snapshot index, so compare entries by log index, not position.
	for a, la := range logs {
		for b, lb := range logs {
			if a >= b || len(la) == 0 || len(lb) == 0 {
				continue
			}
			byIndex := make(map[uint64]common.Entry, len(lb))
			for _, e := range lb {
				byIndex[e.Index] = e
			}
			for _, x := range la {
				y, ok := byIndex[x.Index]
				if !ok {
					continue
				}
				if !x.SameAs(y) || x.NS != y.NS || x.Key != y.Key || x.Version != y.Version || string(x.Value) != string(y.Value) {
					c.t.Fatalf("property 3 violated: %s and %s differ at index %d: %+v vs %+v", a, b, x.Index, x, y)
				}
			}
		}
	}
}
