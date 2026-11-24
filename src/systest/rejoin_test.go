package systest

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentmem/common"
)

// === Rejoining: a restarted or partitioned server comes back as a backup ===

// A backup is killed, misses many writes, and is restarted. It must rejoin as
// joining, be caught up, become a backup, and then be able to carry the data
// alone: we kill both other servers and read every acknowledged write from it.
func TestRestartedBackupRejoinsAndCatchesUp(t *testing.T) {
	c := NewCluster(t, 3, 40)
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
	for i := 0; i < 20; i++ {
		put(fmt.Sprintf("before-%d", i), fmt.Sprint(i))
	}

	b := c.View().Backups[0]
	c.Kill(b)
	c.WaitView(func(v common.View) bool { return !v.Has(b) }, 2*time.Second)
	for i := 0; i < 300; i++ { // more than one replication batch behind
		put(fmt.Sprintf("missed-%d", i), fmt.Sprint(i))
	}

	c.Restart(b)
	v := c.WaitView(func(v common.View) bool { return v.IsJoining(b) || v.IsBackup(b) }, 2*time.Second)
	t.Logf("%s back in view %d (joining=%v)", b, v.Num, v.IsJoining(b))
	v = c.WaitRejoined(b, 3*time.Second)
	if v.Primary == b {
		t.Fatalf("restarted %s became coordinator: %+v", b, v)
	}
	for i := 0; i < 10; i++ {
		put(fmt.Sprintf("after-%d", i), fmt.Sprint(i))
	}
	c.CheckAppliedPrefix()

	// The rejoined backup alone must hold every acknowledged write.
	for _, name := range v.Members() {
		if name != b {
			c.Kill(name)
		}
	}
	c.WaitView(func(v common.View) bool { return v.Primary == b }, 2*time.Second)
	reader := c.Clerk("reader")
	for k, want := range acked {
		got, _, err := reader.StrongGet("notes", k)
		if err != nil || string(got) != want {
			t.Fatalf("after losing every other server: %s = %q, %v; want %q", k, got, err, want)
		}
	}
	t.Logf("rejoined %s alone served all %d acknowledged writes", b, len(acked))
}

// The coordinator is partitioned with a client that keeps writing. Those
// writes never commit, but they sit at the end of its log. After the heal it
// rejoins, and must drop them: if it kept them, then after it is promoted
// they would come back as writes nobody acknowledged.
//
// The new coordinator writes nothing in between, so its log stays shorter
// than the stale one. (Any write it made at those indexes would replace the
// stale entries through the ordinary conflict check, hiding the problem.)
func TestRejoinDropsStaleUncommittedEntries(t *testing.T) {
	c := NewCluster(t, 3, 41)
	c.WaitServing(2 * time.Second)
	old := c.View().Primary

	ckNew := c.Clerk("cnew")
	ckOld := c.Clerk("cold")
	if _, err := ckNew.Put("notes", "budget", []byte("2000")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ckOld.StrongGet("notes", "budget"); err != nil { // learn the coordinator
		t.Fatal(err)
	}

	c.Net.Partition([]string{old, "cold"})
	ckOld.Timeout = 30 * time.Millisecond
	var stop atomic.Bool
	var oldWrites atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // each new Put is a new uncommitted entry on the old coordinator
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			ckOld.Put("notes", "budget", []byte(fmt.Sprintf("OLD-%d", i)))
			oldWrites.Add(1)
		}
	}()

	c.WaitView(func(v common.View) bool { return v.Primary != old }, 2*time.Second)
	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	staleTail := c.Servers[old].Status().LastIndex
	newLast := c.Servers[c.View().Primary].Status().LastIndex
	t.Logf("old coordinator tried %d writes; its log ends at %d, the new coordinator's at %d",
		oldWrites.Load(), staleTail, newLast)
	if staleTail <= newLast {
		t.Fatalf("setup: old coordinator's stale log (%d) should be longer than the new one (%d)", staleTail, newLast)
	}

	c.Net.Heal()
	v := c.WaitRejoined(old, 3*time.Second)
	c.CheckAppliedPrefix()

	// Leave the old coordinator alone, so it is promoted with its own log.
	for _, name := range v.Members() {
		if name != old {
			c.Kill(name)
		}
	}
	c.WaitView(func(v common.View) bool { return v.Primary == old }, 2*time.Second)
	got, ver, err := c.Clerk("reader").StrongGet("notes", "budget")
	if err != nil || string(got) != "2000" || ver != 1 {
		t.Fatalf("budget = %q version %d, %v; want the only acknowledged write, \"2000\" version 1 (stale entries resurfaced?)", got, ver, err)
	}
	for _, e := range c.Servers[old].AppliedEntries() {
		if e.Key == "budget" && len(e.Value) >= 3 && string(e.Value[:3]) == "OLD" {
			t.Fatalf("stale uncommitted write %q (index %d) was applied after rejoining", e.Value, e.Index)
		}
	}
}
