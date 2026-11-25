package systest

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
	"agentmem/transport"
)

// === Property 2: linearizability, checked with Porcupine ===

// agentLoop runs random strong operations from one client until stop is set.
// Keys: plain keys x0..x2, list keys L0..L1 (no key extends another, so
// Scan(ns, key) reads exactly one key), and CAS task keys t0..t2.
func agentLoop(rec *Recorder, id int, ck *client.Clerk, seed int64, stop *atomic.Bool) {
	rng := rand.New(rand.NewSource(seed))
	seen := make(map[string]uint64) // versions this client has seen, for CAS
	for i := 0; !stop.Load(); i++ {
		v := fmt.Sprintf("c%d-%d", id, i)
		switch rng.Intn(6) {
		case 0:
			rec.Put(id, ck, "lin", fmt.Sprintf("x%d", rng.Intn(3)), v)
		case 1:
			rec.StrongGet(id, ck, "lin", fmt.Sprintf("x%d", rng.Intn(3)))
		case 2:
			rec.Append(id, ck, "lin", fmt.Sprintf("L%d", rng.Intn(2)), v)
		case 3:
			rec.ScanKey(id, ck, "lin", fmt.Sprintf("L%d", rng.Intn(2)))
		case 4:
			k := fmt.Sprintf("t%d", rng.Intn(3))
			rec.CAS(id, ck, "lin", k, seen[k], v)
			if _, ver, err := ck.StrongGet("lin", k); err == nil {
				seen[k] = ver // not recorded: only used to pick the next expected version
			}
		case 5:
			rec.StrongGet(id, ck, "lin", fmt.Sprintf("t%d", rng.Intn(3)))
		}
	}
}

// Random operations from several clients while a nemesis injects every
// fault in the failure model: a lossy network (drops, duplicates, delays
// that reorder), coordinator crashes with restart and rejoin, backup
// crashes, and partitions of the coordinator. The whole history must be
// linearizable.
func TestLinearizableUnderFaults(t *testing.T) {
	c := NewCluster(t, 3, 70)
	c.WaitServing(2 * time.Second)
	c.Net.SetFaults(transport.Faults{DropRequest: 0.03, DropReply: 0.03, Duplicate: 0.05, MaxDelay: 3 * time.Millisecond})

	rec := NewRecorder()
	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		ck := c.Clerk(fmt.Sprintf("p%d", i))
		ck.Timeout = time.Second
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			agentLoop(rec, i, ck, int64(100+i), &stop)
		}(i)
	}

	// Nemesis: one fault at a time, each followed by recovery, so at least
	// one up-to-date copy always survives (f+1 copies tolerate f failures).
	rng := rand.New(rand.NewSource(7))
	faults := []string{}
	for round := 0; round < 6; round++ {
		time.Sleep(250 * time.Millisecond)
		v := c.View()
		if len(v.Backups) == 0 {
			continue
		}
		switch rng.Intn(3) {
		case 0: // crash the coordinator, then restart it
			c.Kill(v.Primary)
			c.WaitView(func(nv common.View) bool { return nv.Primary != v.Primary }, 3*time.Second)
			time.Sleep(150 * time.Millisecond)
			c.Restart(v.Primary)
			c.WaitRejoined(v.Primary, 5*time.Second)
			faults = append(faults, "kill coordinator "+v.Primary)
		case 1: // crash a backup, then restart it
			b := v.Backups[rng.Intn(len(v.Backups))]
			c.Kill(b)
			time.Sleep(150 * time.Millisecond)
			c.Restart(b)
			c.WaitRejoined(b, 5*time.Second)
			faults = append(faults, "kill backup "+b)
		case 2: // partition the coordinator away, then heal
			c.Net.Partition([]string{v.Primary})
			c.WaitView(func(nv common.View) bool { return nv.Primary != v.Primary }, 3*time.Second)
			time.Sleep(150 * time.Millisecond)
			c.Net.Partition() // heal partitions, keep the lossy network
			c.WaitRejoined(v.Primary, 5*time.Second)
			faults = append(faults, "partition coordinator "+v.Primary)
		}
	}
	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	c.Net.SetFaults(transport.Faults{})

	t.Logf("faults: %v; %d views", faults, len(c.VM.History()))
	if rec.Len() < 100 {
		t.Fatalf("only %d operations recorded; the run did too little to be a useful check", rec.Len())
	}
	rec.Check(t, 60*time.Second)
	c.CheckAppliedPrefix()
}

// The coordinator loses only its link to the view manager. Its backups and
// agents can still reach it, and the agents keep reading through it while
// the view manager promotes a backup. Strong operations must stay
// linearizable (property 2: the old coordinator must stop answering reads
// before the new one acknowledges writes, property 9). Cached reads must
// never be staler than the cache lease allows (properties 4 and 5).
func TestCoordinatorCutOffFromViewManagerOnly(t *testing.T) {
	c := NewCluster(t, 3, 71)
	c.WaitServing(2 * time.Second)
	old := c.View().Primary

	rec := NewRecorder()
	type write struct {
		at      time.Time
		version uint64
	}
	var mu sync.Mutex
	writes := make(map[string][]write) // acknowledged writes per key
	type cachedRead struct {
		key     string
		call    time.Time
		version uint64
	}
	var cached []cachedRead

	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		ck := c.Clerk(fmt.Sprintf("a%d", i))
		ck.Timeout = time.Second
		wg.Add(1)
		go func(id int, ck *client.Clerk) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(200 + id)))
			for n := 0; !stop.Load(); n++ {
				k := fmt.Sprintf("x%d", rng.Intn(2))
				switch rng.Intn(3) {
				case 0: // write, recorded and remembered for the cache check
					call := rec.now()
					ver, err := ck.Put("lin", k, []byte(fmt.Sprintf("a%d-%d", id, n)))
					out, _ := outcome(err)
					out.version = ver
					rec.add(id, linInput{op: linPut, ns: "lin", key: k, value: fmt.Sprintf("a%d-%d", id, n)}, call, out)
					if err == nil {
						mu.Lock()
						writes[k] = append(writes[k], write{time.Now(), ver})
						mu.Unlock()
					}
				case 1:
					rec.StrongGet(id, ck, "lin", k)
				case 2: // cached read: checked for bounded staleness instead
					call := time.Now()
					if _, ver, err := ck.Get("lin", k); err == nil {
						mu.Lock()
						cached = append(cached, cachedRead{k, call, ver})
						mu.Unlock()
					}
				}
			}
		}(i, ck)
	}

	// Read-only agents. An agent that writes leaves the old coordinator as
	// soon as a write there times out; these keep reading through it for
	// as long as it keeps answering, which is exactly what fencing and the
	// read lease must stop.
	for i := 4; i < 6; i++ {
		ck := c.Clerk(fmt.Sprintf("r%d", i))
		ck.Timeout = time.Second
		wg.Add(1)
		go func(id int, ck *client.Clerk) {
			defer wg.Done()
			for n := 0; !stop.Load(); n++ {
				rec.StrongGet(id, ck, "lin", fmt.Sprintf("x%d", n%2))
			}
		}(i, ck)
	}

	time.Sleep(300 * time.Millisecond)
	c.Net.Cut(old, vmName)
	v1 := c.WaitView(func(v common.View) bool { return v.Primary != old }, 3*time.Second)
	time.Sleep(800 * time.Millisecond)
	c.Net.Heal()
	c.WaitRejoined(old, 5*time.Second)
	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	t.Logf("%s cut off from the view manager; %s promoted in view %d; %s rejoined", old, v1.Primary, v1.Num, old)

	// Strong operations: linearizable.
	rec.Check(t, 60*time.Second)

	// Cached reads: no older than the newest write acknowledged more than
	// one cache lease before the read started (plus scheduling slack).
	slack := 20 * time.Millisecond
	mu.Lock()
	defer mu.Unlock()
	for _, r := range cached {
		var need uint64
		for _, w := range writes[r.key] {
			if w.at.Before(r.call.Add(-c.Timing.CacheLease-slack)) && w.version > need {
				need = w.version
			}
		}
		if r.version < need {
			t.Fatalf("properties 4/5 violated: cached read of %s at %v returned version %d; version %d was acknowledged more than a cache lease earlier",
				r.key, r.call.Format("15:04:05.000"), r.version, need)
		}
	}
	t.Logf("%d cached reads were all within the staleness bound", len(cached))
	c.CheckAppliedPrefix()
}
