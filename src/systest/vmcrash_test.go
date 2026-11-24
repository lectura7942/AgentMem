package systest

import (
	"fmt"
	"testing"
	"time"

	"agentmem/common"
)

// === The view manager crashes and recovers from disk ===
//
// Failure model: while the view manager is down, reads and writes continue
// in the current view; failover waits until it restarts.

func TestViewManagerCrashMidRun(t *testing.T) {
	c := NewCluster(t, 3, 60)
	c.WaitServing(2 * time.Second)
	ck := c.Clerk("a1")
	acked := make(map[string]string)
	put := func(k, v string) {
		t.Helper()
		if _, err := ck.Put("notes", k, []byte(v)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
		acked[k] = v
	}
	for i := 0; i < 10; i++ {
		put(fmt.Sprintf("k%d", i), "before")
	}
	v0 := c.View()

	// 1. View manager down: the current view keeps serving reads and writes.
	c.KillVM()
	for i := 0; i < 10; i++ {
		put(fmt.Sprintf("k%d", i), "vm-down")
	}
	for k, want := range acked {
		if got, _, err := ck.StrongGet("notes", k); err != nil || string(got) != want {
			t.Fatalf("read with the view manager down: %s = %q, %v; want %q", k, got, err, want)
		}
	}
	if got, _, err := ck.Get("notes", "k0"); err != nil || string(got) != "vm-down" {
		t.Fatalf("cached read with the view manager down: %q, %v", got, err)
	}

	// 2. The coordinator dies too: no failover is possible until the view
	// manager is back, so writes stop.
	c.Kill(v0.Primary)
	ck.Timeout = 500 * time.Millisecond
	if _, err := ck.Put("notes", "lost", []byte("x")); err == nil {
		t.Fatal("a write succeeded with both the coordinator and the view manager down")
	}
	ck.Timeout = 5 * time.Second
	if v := c.View(); v.Num != v0.Num {
		t.Fatalf("view changed while the view manager was down: %+v", v)
	}

	// 3. The view manager restarts from disk: it continues from the saved
	// view, then fails over.
	restartAt := time.Now()
	c.RestartVM()
	if v := c.View(); v.Num != v0.Num || v.Primary != v0.Primary {
		t.Fatalf("restarted view manager has view %+v; want the saved %+v", v, v0)
	}
	v1 := c.WaitView(func(v common.View) bool { return v.Primary != v0.Primary }, 3*time.Second)
	if v1.Num <= v0.Num {
		t.Fatalf("view number went from %d to %d", v0.Num, v1.Num)
	}
	put("after", "x")
	resumed := time.Since(restartAt)
	bound := c.Timing.DeadTimeout + c.Timing.PromotionWait + 10*c.Timing.PingInterval + 300*time.Millisecond
	if resumed > bound {
		t.Fatalf("writes resumed %v after the view manager restarted; bound %v", resumed, bound)
	}
	t.Logf("view %d -> %d; writes resumed %v after the view manager restarted (bound %v)", v0.Num, v1.Num, resumed, bound)

	// Nothing acknowledged was lost.
	for k, want := range acked {
		if got, _, err := ck.StrongGet("notes", k); err != nil || string(got) != want {
			t.Fatalf("after failover: %s = %q, %v; want %q", k, got, err, want)
		}
	}
	c.CheckAppliedPrefix()
}

// The view manager crashes right after making a view change. The restarted
// one must remember that view: reusing its number for a different
// configuration would defeat fencing.
func TestViewManagerRemembersViewsAcrossCrash(t *testing.T) {
	c := NewCluster(t, 3, 61)
	c.WaitServing(2 * time.Second)
	v0 := c.View()
	b := v0.Backups[0]
	c.Kill(b)
	v1 := c.WaitView(func(v common.View) bool { return !v.Has(b) }, 2*time.Second)

	c.KillVM()
	c.RestartVM()
	if v := c.View(); v.Num != v1.Num || v.IsBackup(b) {
		t.Fatalf("restarted view manager is at %+v; want the saved %+v", v, v1)
	}
	for _, s := range v1.Members() {
		if st := c.Servers[s].Status(); st.View > c.View().Num {
			t.Fatalf("%s knows view %d, newer than the restarted view manager's %d", s, st.View, c.View().Num)
		}
	}
	if _, err := c.Clerk("a1").Put("notes", "k", []byte("v")); err != nil {
		t.Fatalf("Put after the view manager restarted: %v", err)
	}
}
