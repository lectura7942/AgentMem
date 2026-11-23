package systest

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
)

// === Invalidation before ack (property 4) ===

// Many agents cache a key while one agent keeps writing it. A Get that starts after a Put was acknowledged must return
// that write or a newer one, even when it is served from the cache
func TestInvalidationBeforeAck(t *testing.T) {
	c := NewCluster(t, 3, 20)
	c.WaitServing(2 * time.Second)
	writer := c.Clerk("planner")
	if _, err := writer.Put("notes", "budget", []byte("1")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	const nReaders = 8
	readers := make([]*client.Clerk, nReaders)
	for i := range readers {
		readers[i] = c.Clerk(fmt.Sprintf("r%d", i))
		for j := 0; j < 2; j++ {
			if val, ver, err := readers[i].Get("notes", "budget"); err != nil || string(val) != "1" || ver != 1 {
				t.Fatalf("reader %d Get = %q, %d, %v; want \"1\", 1", i, val, ver, err)
			}
		}
		// Check the cache is really used, so the test can't pass because every Get went to the coordinator
		if hits, _ := readers[i].CacheStats(); hits != 1 {
			t.Fatalf("reader %d had %d cache hits after two Gets; want 1", i, hits)
		}
	}

	// ackedAt[v] is when the Put that made version v returned to the writer
	const nWrites = 20
	var mu sync.Mutex
	ackedAt := map[uint64]time.Time{1: time.Now()}
	type read struct {
		start   time.Time
		version uint64
		value   string
	}
	var reads []read
	var stop atomic.Bool
	var wg sync.WaitGroup
	for _, r := range readers {
		wg.Add(1)
		go func(r *client.Clerk) {
			defer wg.Done()
			for !stop.Load() {
				start := time.Now()
				val, ver, err := r.Get("notes", "budget")
				if err != nil {
					t.Errorf("%s Get: %v", r.ID(), err)
					return
				}
				mu.Lock()
				reads = append(reads, read{start, ver, string(val)})
				mu.Unlock()
			}
		}(r)
	}
	for v := uint64(2); v <= nWrites+1; v++ {
		got, err := writer.Put("notes", "budget", []byte(strconv.FormatUint(v, 10)))
		if err != nil || got != v {
			t.Fatalf("Put %d = %d, %v", v, got, err)
		}
		mu.Lock()
		ackedAt[v] = time.Now()
		mu.Unlock()
		time.Sleep(5 * time.Millisecond) // let readers re-cache between writes
	}
	stop.Store(true)
	wg.Wait()

	for _, rd := range reads {
		// The newest write acknowledged before this read started
		var newest uint64
		for v, at := range ackedAt {
			if at.Before(rd.start) && v > newest {
				newest = v
			}
		}
		if rd.version < newest {
			t.Fatalf("property 4: a Get started after version %d was acknowledged returned version %d", newest, rd.version)
		}
		if rd.value != strconv.FormatUint(rd.version, 10) {
			t.Fatalf("Get returned value %q at version %d", rd.value, rd.version)
		}
	}
	var hits uint64
	for _, r := range readers {
		h, _ := r.CacheStats()
		hits += h
	}
	if hits == 0 {
		t.Fatalf("no cache hits during the write stream; the test exercised nothing")
	}
	primary := c.View().Primary
	for _, r := range readers {
		if c.Servers[primary].Disconnected(r.ID()) {
			t.Fatalf("%s was marked disconnected on a fault-free network", r.ID())
		}
	}
	t.Logf("%d reads, %d cache hits, %d writes", len(reads), hits, nWrites)
	c.CheckAppliedPrefix()
}

// An agent that caches a key is cut off. A write to the key must still be acknowledged, after about one InvalidateTimeout,
// and the coordinator must mark the agent disconnected instead of waiting forever
func TestUnreachableCacherDoesNotBlockWrite(t *testing.T) {
	c := NewCluster(t, 3, 21)
	c.WaitServing(2 * time.Second)
	writer, r := c.Clerk("planner"), c.Clerk("r1")
	if _, err := writer.Put("notes", "budget", []byte("1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, _, err := r.Get("notes", "budget"); err != nil {
		t.Fatalf("Get: %v", err)
	}

	c.Net.SetEnabled("r1", false)
	start := time.Now()
	if _, err := writer.Put("notes", "budget", []byte("2")); err != nil {
		t.Fatalf("Put with an unreachable cacher: %v", err)
	}
	took := time.Since(start)
	if bound := c.Timing.InvalidateTimeout + 100*time.Millisecond; took > bound {
		t.Fatalf("Put took %v with an unreachable cacher; want at most %v", took, bound)
	}
	if !c.Servers[c.View().Primary].Disconnected("r1") {
		t.Fatalf("r1 missed an invalidation but was not marked disconnected")
	}
	t.Logf("Put with an unreachable cacher took %v", took)
}

// === Bounded staleness of cached reads (property 5) ===

// An agent caches a key and is then partitioned while another agent writes the key. The partitioned agent may serve its
// stale copy for at most CacheLease after the write was acknowledged; after that it must not return the old version
func TestPartitionedCacherBoundedStaleness(t *testing.T) {
	c := NewCluster(t, 3, 22)
	c.WaitServing(2 * time.Second)
	writer, r := c.Clerk("planner"), c.Clerk("r1")
	r.Timeout = 50 * time.Millisecond // fail fast while partitioned
	// Longer than the ~InvalidateTimeout the write waits, so the agent is seen serving its stale copy inside the bound
	r.CacheLease = 300 * time.Millisecond
	lease := r.CacheLease
	if _, err := writer.Put("notes", "budget", []byte("1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, _, err := r.Get("notes", "budget"); err != nil {
			t.Fatalf("Get: %v", err)
		}
	}
	if hits, _ := r.CacheStats(); hits != 1 {
		t.Fatalf("r1 had %d cache hits; want 1, so the key is cached before the partition", hits)
	}

	c.Net.SetEnabled("r1", false)
	if _, err := writer.Put("notes", "budget", []byte("2")); err != nil {
		t.Fatalf("Put during partition: %v", err)
	}
	staleUntil := time.Now().Add(lease)

	staleServed, refused := 0, 0
	for time.Now().Before(staleUntil.Add(150 * time.Millisecond)) {
		start := time.Now()
		_, ver, err := r.Get("notes", "budget")
		switch {
		case err != nil:
			refused++
		case ver < 2 && start.After(staleUntil):
			t.Fatalf("property 5: partitioned agent returned version %d %v after the write was acknowledged (bound %v)",
				ver, start.Sub(staleUntil)+lease, lease)
		case ver < 2:
			staleServed++
		}
	}
	// The agent can't reach the coordinator, so once its lease ends every Get must fail
	if refused == 0 {
		t.Fatalf("partitioned agent never stopped serving from its cache")
	}

	c.Net.SetEnabled("r1", true)
	r.Timeout = 2 * time.Second
	if val, ver, err := r.Get("notes", "budget"); err != nil || ver != 2 || string(val) != "2" {
		t.Fatalf("after heal Get = %q, %d, %v; want \"2\", 2", val, ver, err)
	}
	t.Logf("partitioned agent served its stale copy %d times within the bound, then refused %d Gets", staleServed, refused)
}

// An agent misses an invalidation during a short partition, but its lease is long enough to still be valid when the
// partition heals. Its next KeepAlive reports a higher disconnect epoch, so it must clear its cache right away
// instead of serving the stale copy until the lease ends
func TestDisconnectedCacherClearsOnReconnect(t *testing.T) {
	c := NewCluster(t, 3, 23)
	c.WaitServing(2 * time.Second)
	writer, r := c.Clerk("planner"), c.Clerk("r1")
	r.CacheLease = 2 * time.Second // much longer than the partition, so only the epoch can clear the cache
	if _, err := writer.Put("notes", "budget", []byte("1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, _, err := r.Get("notes", "budget"); err != nil {
		t.Fatalf("Get: %v", err)
	}

	c.Net.SetEnabled("r1", false)
	if _, err := writer.Put("notes", "budget", []byte("2")); err != nil {
		t.Fatalf("Put during partition: %v", err)
	}
	if !c.Servers[c.View().Primary].Disconnected("r1") {
		t.Fatalf("r1 missed an invalidation but was not marked disconnected")
	}
	c.Net.SetEnabled("r1", true)
	healed := time.Now()

	// Within a few keep-alive intervals the agent must see the new epoch and drop the stale copy
	deadline := healed.Add(10*c.Timing.KeepAliveInterval + 100*time.Millisecond)
	for {
		_, ver, err := r.Get("notes", "budget")
		if err == nil && ver == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("agent still served version %d (%v) %v after reconnecting; its lease runs %v",
				ver, err, time.Since(healed), r.CacheLease)
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Logf("reconnected agent dropped its stale copy %v after the partition healed", time.Since(healed))
}

// === Cache reset on view change (property 6) ===

// The coordinator is cut off from the view manager and the backups, but its agents can still reach it. It keeps
// renewing their cache leases until its own read lease runs out, and each agent then serves its cache for up to one
// more CacheLease. Meanwhile a new coordinator takes over and a write changes the cached key. No agent may serve its
// old-view copy once that write is acknowledged.
//
// Failure detection is made fast (DeadTimeout 20 ms) so the new coordinator is ready as early as possible: the test
// then depends only on PromotionWait covering LeaseTimeout + CacheLease, not on the default DeadTimeout's slack
func TestCacheResetOnViewChange(t *testing.T) {
	timing := common.DefaultTiming()
	timing.PingInterval = 5 * time.Millisecond
	timing.DeadTimeout = 20 * time.Millisecond
	// Renew leases often, so agents hold them as long after the cut as the design allows
	timing.ReplicateInterval = 2 * time.Millisecond
	timing.KeepAliveInterval = 2 * time.Millisecond
	c := NewClusterWithTiming(t, 3, 24, timing)
	c.WaitServing(2 * time.Second)
	v0 := c.View()
	old := v0.Primary

	writer := c.Clerk("planner")
	if _, err := writer.Put("notes", "budget", []byte("1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	const nReaders = 4
	readers := make([]*client.Clerk, nReaders)
	ids := []string{old}
	for i := range readers {
		readers[i] = c.Clerk(fmt.Sprintf("r%d", i))
		readers[i].Timeout = 30 * time.Millisecond // fail fast once the old coordinator stops answering
		ids = append(ids, readers[i].ID())
		if _, _, err := readers[i].Get("notes", "budget"); err != nil {
			t.Fatalf("reader %d Get: %v", i, err)
		}
	}

	// The old coordinator and its agents on one side; the view manager, backups and writer on the other
	c.Net.Partition(ids)
	cut := time.Now()

	type read struct {
		start   time.Time
		version uint64
		err     error
	}
	var mu sync.Mutex
	var reads []read
	var stop atomic.Bool
	var wg sync.WaitGroup
	for _, r := range readers {
		wg.Add(1)
		go func(r *client.Clerk) {
			defer wg.Done()
			for !stop.Load() {
				start := time.Now()
				_, ver, err := r.Get("notes", "budget")
				mu.Lock()
				reads = append(reads, read{start, ver, err})
				mu.Unlock()
			}
		}(r)
	}

	// The writer follows the view manager to the new coordinator; this Put is acknowledged as soon as it is ready
	if _, err := writer.Put("notes", "budget", []byte("2")); err != nil {
		t.Fatalf("Put on the new coordinator: %v", err)
	}
	acked := time.Now()
	if v := c.View(); v.Primary == old || v.Num <= v0.Num {
		t.Fatalf("write acknowledged but the view is still %+v", v)
	}
	time.Sleep(c.Timing.CacheLease + 100*time.Millisecond)
	stop.Store(true)
	wg.Wait()

	oldServed, after := 0, 0
	var lastOld time.Time
	for _, rd := range reads {
		if rd.err != nil || rd.version >= 2 {
			continue
		}
		if rd.start.After(acked) {
			t.Fatalf("property 6: an agent served version %d from the old view %v after the new coordinator acknowledged version 2",
				rd.version, rd.start.Sub(acked))
		}
		oldServed++
		if rd.start.After(cut) {
			after++
		}
		if rd.start.After(lastOld) {
			lastOld = rd.start
		}
	}
	if after == 0 {
		t.Fatalf("agents served nothing from their caches after the partition; the test exercised nothing")
	}

	// After the partition heals, agents find the new coordinator, clear their old-view caches and read version 2
	c.Net.Heal()
	for i, r := range readers {
		r.Timeout = 2 * time.Second
		if _, ver, err := r.Get("notes", "budget"); err != nil || ver != 2 {
			t.Fatalf("reader %d after heal: version %d, %v; want 2", i, ver, err)
		}
	}
	t.Logf("agents served the old view %d times after the cut, the last %v after it; the new coordinator acknowledged a write %v after the cut",
		after, lastOld.Sub(cut), acked.Sub(cut))
}
