package systest

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentmem/client"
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
