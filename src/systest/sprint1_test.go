package systest

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentmem/common"
	"agentmem/transport"
)

// Normal case end to end: Put, Get, CAS through the coordinator.
func TestBasicOps(t *testing.T) {
	c := NewCluster(t, 3, 1)
	ck := c.Clerk("a1")

	v, err := ck.Put("notes", "budget", []byte("2000"))
	if err != nil || v != 1 {
		t.Fatalf("Put: v=%d err=%v", v, err)
	}
	val, ver, err := ck.Get("notes", "budget")
	if err != nil || string(val) != "2000" || ver != 1 {
		t.Fatalf("Get: %q v%d %v", val, ver, err)
	}
	ok, ver, err := ck.CAS("notes", "budget", 1, []byte("1500"))
	if err != nil || !ok || ver != 2 {
		t.Fatalf("CAS should swap: ok=%v v=%d err=%v", ok, ver, err)
	}
	ok, ver, err = ck.CAS("notes", "budget", 1, []byte("999"))
	if err != nil || ok || ver != 2 {
		t.Fatalf("stale CAS should fail with current version 2: ok=%v v=%d err=%v", ok, ver, err)
	}
	if _, _, err := ck.Get("notes", "missing"); err == nil {
		t.Fatal("Get of missing key should fail")
	}
	// Every server applied the same log: the Put and the successful CAS
	// (a failed CAS writes no entry).
	time.Sleep(50 * time.Millisecond)
	c.CheckAppliedPrefix()
	for name, s := range c.Servers {
		if st := s.Status(); st.Applied != 2 {
			t.Fatalf("%s applied only %d entries", name, st.Applied)
		}
	}
}

// Properties 1 (durability), 9 (fencing) and 11 (liveness): kill the
// coordinator during a stream of writes.
func TestKillCoordinatorDuringWrites(t *testing.T) {
	c := NewCluster(t, 3, 2)
	c.WaitServing(2 * time.Second)
	v0 := c.View()

	var mu sync.Mutex
	acked := make(map[string]string)
	// When each acknowledged Put started and when it returned. Property 11 only
	// counts writes that started after the kill: a write committed by the old
	// coordinator can return a few microseconds after the kill, which would
	// make writes look like they "resumed" before any failover happened.
	type ackedWrite struct{ start, ack time.Time }
	var writes []ackedWrite
	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ck := c.Clerk(fmt.Sprintf("w%d", w))
			for i := 0; !stop.Load(); i++ {
				key := fmt.Sprintf("w%d-%d", w, i)
				val := fmt.Sprintf("v%d-%d", w, i)
				start := time.Now()
				if _, err := ck.Put("findings", key, []byte(val)); err == nil {
					mu.Lock()
					acked[key] = val
					writes = append(writes, ackedWrite{start: start, ack: time.Now()})
					mu.Unlock()
				}
			}
		}(w)
	}

	time.Sleep(300 * time.Millisecond)
	killAt := time.Now()
	c.Kill(v0.Primary)
	v1 := c.WaitView(func(v common.View) bool { return v.Primary != v0.Primary }, 2*time.Second)

	// Property 11: writes resume within heartbeat timeout + a view change
	// round + the promotion wait (plus slack for retries).
	bound := c.Timing.DeadTimeout + c.Timing.PromotionWait + 10*c.Timing.PingInterval + 200*time.Millisecond
	var resumed time.Duration
	deadline := time.Now().Add(3 * time.Second)
	for resumed == 0 && time.Now().Before(deadline) {
		mu.Lock()
		for _, w := range writes {
			if w.start.After(killAt) {
				resumed = w.ack.Sub(killAt)
				break
			}
		}
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	if resumed == 0 {
		t.Fatal("property 11: no write succeeded after the coordinator crash")
	}
	if resumed > bound {
		t.Fatalf("property 11: writes resumed after %v, bound is %v", resumed, bound)
	}
	t.Logf("writes resumed %v after kill (bound %v); new coordinator %s", resumed, bound, v1.Primary)

	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	// Property 1: every acknowledged write survives. Check after this failure
	// and again after a second one (f = 2 with three servers).
	check := func(when string) {
		ck := c.Clerk("reader-" + when)
		for k, want := range acked {
			got, _, err := ck.StrongGet("findings", k)
			if err != nil || string(got) != want {
				t.Fatalf("property 1 (%s): %s = %q, %v; want %q", when, k, got, err, want)
			}
		}
	}
	check("after-1-failure")
	c.Kill(v1.Primary)
	c.WaitView(func(v common.View) bool { return v.Primary != v1.Primary }, 2*time.Second)
	check("after-2-failures")
	t.Logf("%d acknowledged writes survived two coordinator failures", len(acked))

	// Property 9: every acknowledged write is in the last coordinator's log.
	last := c.Servers[c.View().Primary].AppliedEntries()
	inLog := make(map[string]string)
	for _, e := range last {
		inLog[e.Key] = string(e.Value)
	}
	for k, want := range acked {
		if inLog[k] != want {
			t.Fatalf("property 9: acknowledged %s=%q missing from the final coordinator's log", k, want)
		}
	}
	c.CheckAppliedPrefix()
}

// Property 7 (CAS exclusivity): agents race to claim tasks, with a
// coordinator crash in the middle of the race.
func TestCASRace(t *testing.T) {
	c := NewCluster(t, 3, 3)
	c.WaitServing(2 * time.Second)
	runCASRace(t, c, 20, 8, 10)
}

// Property 7 again, on a lossy network that drops, duplicates and
// reorders messages.
func TestCASRaceLossy(t *testing.T) {
	c := NewCluster(t, 3, 4)
	c.WaitServing(2 * time.Second)
	c.Net.SetFaults(transport.Faults{DropRequest: 0.1, DropReply: 0.1, Duplicate: 0.1, MaxDelay: 5 * time.Millisecond})
	runCASRace(t, c, 10, 6, -1)
}

// runCASRace has nAgents race on nTasks tasks. If crashRound >= 0, the
// coordinator is killed at the start of that round.
func runCASRace(t *testing.T, c *Cluster, nTasks, nAgents, crashRound int) {
	agents := make([]string, nAgents)
	for i := range agents {
		agents[i] = fmt.Sprintf("agent%d", i)
	}
	clerks := make(map[string]interface {
		CAS(ns, key string, expected uint64, value []byte) (bool, uint64, error)
	})
	for _, a := range agents {
		clerks[a] = c.Clerk(a)
	}

	for task := 0; task < nTasks; task++ {
		key := fmt.Sprintf("t%d", task)
		if task == crashRound {
			go c.Kill(c.View().Primary)
		}
		var mu sync.Mutex
		var winners []string
		var wg sync.WaitGroup
		for _, a := range agents {
			wg.Add(1)
			go func(a string) {
				defer wg.Done()
				ok, _, err := clerks[a].CAS("tasks", key, 0, []byte(a))
				if err == nil && ok {
					mu.Lock()
					winners = append(winners, a)
					mu.Unlock()
				}
			}(a)
		}
		wg.Wait()

		if len(winners) > 1 {
			t.Fatalf("property 7: task %s claimed by %v", key, winners)
		}
		got, ver, err := c.Clerk("checker").StrongGet("tasks", key)
		if err != nil {
			t.Fatalf("task %s unreadable: %v", key, err)
		}
		if ver != 1 {
			t.Fatalf("property 7: task %s has version %d; only one CAS from version 0 may succeed", key, ver)
		}
		if len(winners) == 1 && string(got) != winners[0] {
			t.Fatalf("property 7: %s won task %s but it holds %q", winners[0], key, got)
		}
		// Without failures or message loss, exactly one claim must be
		// reported. (Without the Sprint 2 duplicate table, a retried CAS
		// that already succeeded can report false, so we allow zero only
		// when faults were injected.)
		if len(winners) == 0 && crashRound >= 0 && task != crashRound {
			t.Fatalf("task %s: no agent was told it won", key)
		}
	}
	c.CheckAppliedPrefix()
}

// Properties 3 (single order) and 9 (fencing): cut the coordinator and one
// of its clients off from everyone else, then heal.
func TestPartitionOldCoordinator(t *testing.T) {
	c := NewCluster(t, 3, 5)
	c.WaitServing(2 * time.Second)
	v0 := c.View()
	old := v0.Primary

	ckNew := c.Clerk("cnew")
	ckOld := c.Clerk("cold")       // Cut-off writer
	ckOldR := c.Clerk("cold-read") // Cut-off reader
	if _, err := ckNew.Put("notes", "budget", []byte("2000")); err != nil {
		t.Fatal(err)
	}
	// Both cut-off clients learn the coordinator before the partition
	for _, ck := range []interface {
		StrongGet(ns, key string) ([]byte, uint64, error)
	}{ckOld, ckOldR} {
		if _, _, err := ck.StrongGet("notes", "budget"); err != nil {
			t.Fatal(err)
		}
	}

	c.Net.Partition([]string{old, "cold", "cold-read"})
	partAt := time.Now()

	// The cut-off clients keep trying to write and read through the old
	// coordinator. No write may succeed, and reads must stop once its lease
	// runs out. Writes and reads run in separate goroutines: a write blocks
	// for the whole WriteTimeout (500ms), which is longer than the lease
	// (100ms), so reads issued after writes would never land inside the lease.
	ckOld.Timeout = 200 * time.Millisecond
	ckOldR.Timeout = 200 * time.Millisecond
	var oldWriteOK atomic.Bool
	var mu sync.Mutex
	var oldReads []time.Time
	var stop atomic.Bool
	var cut sync.WaitGroup
	cut.Add(2)
	go func() {
		defer cut.Done()
		for !stop.Load() {
			if _, err := ckOld.Put("notes", "budget", []byte("OLD")); err == nil {
				oldWriteOK.Store(true)
			}
		}
	}()
	go func() {
		defer cut.Done()
		for !stop.Load() {
			if _, _, err := ckOldR.StrongGet("notes", "budget"); err == nil {
				mu.Lock()
				oldReads = append(oldReads, time.Now())
				mu.Unlock()
			}
		}
	}()

	v1 := c.WaitView(func(v common.View) bool { return v.Primary != old }, 2*time.Second)
	var firstNewAck time.Time
	for i := 0; i < 20; i++ {
		if _, err := ckNew.Put("notes", "budget", []byte(fmt.Sprint(1500-i))); err != nil {
			t.Fatalf("write on the majority side failed: %v", err)
		}
		if i == 0 {
			firstNewAck = time.Now()
		}
	}
	stop.Store(true)
	cut.Wait()

	if oldWriteOK.Load() {
		t.Fatal("property 9: the partitioned old coordinator acknowledged a write")
	}
	mu.Lock()
	// The old coordinator should answer reads until its lease runs out. If it
	// answered none, the lease checks below passed without checking anything.
	if len(oldReads) == 0 {
		mu.Unlock()
		t.Fatal("setup: the old coordinator answered no reads, so the read lease was never exercised")
	}
	for _, at := range oldReads {
		if !at.Before(firstNewAck) {
			t.Fatalf("property 9: old coordinator answered a read at +%v, after the new view's first write at +%v",
				at.Sub(partAt), firstNewAck.Sub(partAt))
		}
		if at.Sub(partAt) > c.Timing.LeaseTimeout+50*time.Millisecond {
			t.Fatalf("old coordinator answered a read %v after the partition; lease is %v", at.Sub(partAt), c.Timing.LeaseTimeout)
		}
	}
	mu.Unlock()
	t.Logf("new coordinator %s (view %d); old coordinator answered %d reads, all before its lease ran out",
		v1.Primary, v1.Num, len(oldReads))

	c.Net.Heal()
	deadline := time.Now().Add(time.Second)
	for c.Servers[old].Status().Role == "coordinator" {
		if time.Now().After(deadline) {
			t.Fatalf("old coordinator still thinks it is coordinator after heal: %+v", c.Servers[old].Status())
		}
		time.Sleep(5 * time.Millisecond)
	}
	var reply common.PutReply
	err := c.Net.Endpoint("cold").Call(old, "Put", &common.PutArgs{NS: "notes", Key: "budget", Value: []byte("OLD")}, &reply)
	if err == nil && reply.Err == common.OK {
		t.Fatal("property 9: old coordinator accepted a write after heal")
	}

	got, _, err := ckNew.StrongGet("notes", "budget")
	if err != nil || string(got) != "1481" {
		t.Fatalf("final budget = %q, %v; want 1481", got, err)
	}
	c.CheckAppliedPrefix()
}
