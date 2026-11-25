package systest

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
)

// === Property 1b: durability across a full restart ===
//
// Every server crashes at once, mid-stream, and all restart on their own
// disks. Every acknowledged write must still be readable afterwards, and
// writes in flight during the outage, retried across it, must be applied
// exactly once.
//
// It runs in two ways, which take different paths back:
//
//   - same-view: the view manager crashes too and every server restarts at
//     once. The restarted view manager gives every member a grace period, so
//     all return into the saved view (view 1 here) without a view change:
//     the old coordinator is coordinator again, in the view where its
//     earlier incarnation granted leases it no longer knows about.
//   - new-view: the view manager stays up and the old coordinator comes back
//     first. The view manager kept the last view while nobody was alive; now
//     it moves to a view without the still-dead backups, which then rejoin
//     as joining servers.
//
// Each also runs with and without checkpoints, so recovery comes from the
// WAL alone or from a snapshot plus the WAL after it.

func TestFullRestart(t *testing.T) {
	for i, tc := range []struct {
		name            string
		sameView        bool
		checkpointEvery uint64
	}{
		{"same-view/wal-only", true, 0},
		{"same-view/checkpoint", true, 16},
		{"new-view/wal-only", false, 0},
		{"new-view/checkpoint", false, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testFullRestart(t, int64(60+i), tc.sameView, tc.checkpointEvery)
		})
	}
}

// writer appends its own items to findings/<id> and overwrites its own keys
// notes/<id>-k<j%5>, recording every write it was told succeeded. Its clerk
// retries for long enough to ride out the outage, so a write in flight at
// the crash finishes after the restart.
type writer struct {
	ck      *client.Clerk
	appends []string          // acknowledged Append items, in order
	puts    map[string]string // key -> last acknowledged value
}

func (w *writer) run(t *testing.T, stop <-chan struct{}) {
	for j := 0; ; j++ {
		select {
		case <-stop:
			return
		default:
		}
		item := fmt.Sprintf("%s-%d", w.ck.ID(), j)
		if _, err := w.ck.Append("findings", w.ck.ID(), []byte(item)); err != nil {
			t.Errorf("%s Append %d: %v", w.ck.ID(), j, err)
			return
		}
		w.appends = append(w.appends, item)
		key := fmt.Sprintf("%s-k%d", w.ck.ID(), j%5)
		if _, err := w.ck.Put("notes", key, []byte(item)); err != nil {
			t.Errorf("%s Put %d: %v", w.ck.ID(), j, err)
			return
		}
		w.puts[key] = item
	}
}

func testFullRestart(t *testing.T, seed int64, sameView bool, checkpointEvery uint64) {
	c := NewClusterWithOptions(t, 3, seed, ClusterOptions{CheckpointEvery: checkpointEvery})
	c.WaitServing(2 * time.Second)

	// A cached reader, so the test also catches a restarted coordinator that
	// acknowledges a write while a client still serves its pre-crash copy.
	flagger, reader := c.Clerk("flagger"), c.Clerk("reader")
	if _, err := flagger.Put("notes", "flag", []byte("before")); err != nil {
		t.Fatalf("Put flag: %v", err)
	}

	writers := make([]*writer, 3)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	// Stop the writers and wait for them before the test can end, also when
	// a t.Fatalf ends it early: a writer that reports an error after the test
	// completed panics and takes every later test down with it. A writer
	// stops after its current write, which retries for at most its clerk's
	// Timeout.
	stopWriters := sync.OnceFunc(func() {
		close(stop)
		wg.Wait()
	})
	defer stopWriters()
	for i := range writers {
		ck := c.Clerk(fmt.Sprintf("w%d", i))
		ck.Timeout = 10 * time.Second
		writers[i] = &writer{ck: ck, puts: make(map[string]string)}
		wg.Add(1)
		go func(w *writer) {
			defer wg.Done()
			w.run(t, stop)
		}(writers[i])
	}
	time.Sleep(300 * time.Millisecond)

	// Refresh the reader's cached copy (and its lease) right before the crash.
	if v, _, err := reader.Get("notes", "flag"); err != nil || string(v) != "before" {
		t.Fatalf("reader Get flag before the crash: %q, %v", v, err)
	}

	// Every server crashes at once (with the view manager, for same-view).
	if sameView {
		c.KillVM()
	}
	for _, name := range c.Names {
		c.Kill(name)
	}
	viewAtCrash := c.View()
	old := viewAtCrash.Primary

	// All come back on their own disks. Same-view: right away, within the
	// reader's cache lease, so it still trusts its pre-crash copy.
	c.RecoverAll()
	if sameView {
		c.RestartVM()
		for _, name := range c.Names {
			c.Resume(name)
		}
	} else {
		c.Resume(old)
		c.WaitView(func(v common.View) bool { return v.Num > viewAtCrash.Num && len(v.Backups) == 0 }, 2*time.Second)
		for _, name := range c.Names {
			if name != old {
				c.Resume(name)
			}
		}
	}

	// The first write after the restart: once it is acknowledged, no
	// connected client may return the older value (property 4).
	if _, err := flagger.Put("notes", "flag", []byte("after")); err != nil {
		t.Fatalf("Put flag after the restart: %v", err)
	}
	if v, _, err := reader.Get("notes", "flag"); err != nil || string(v) != "after" {
		t.Fatalf("property 4: reader got flag=%q (%v) after the write of %q was acknowledged", v, err, "after")
	}

	// Let the writers' in-flight writes finish and add a few more, then stop.
	time.Sleep(300 * time.Millisecond)
	stopWriters()
	if t.Failed() {
		return
	}

	// Property 1b: every acknowledged write survived; property 8: none was
	// applied twice, even when its retry crossed the outage.
	check := c.Clerk("checker")
	for _, w := range writers {
		kvs, err := check.Scan("findings", w.ck.ID())
		if err != nil || len(kvs) != 1 {
			t.Fatalf("Scan findings/%s: %+v, %v", w.ck.ID(), kvs, err)
		}
		var got []string
		for _, it := range kvs[0].Items {
			got = append(got, string(it))
		}
		if !reflect.DeepEqual(got, w.appends) {
			t.Fatalf("properties 1b/8: findings/%s = %v; want the %d acknowledged items %v, each once and in order",
				w.ck.ID(), got, len(w.appends), w.appends)
		}
		for key, want := range w.puts {
			v, _, err := check.StrongGet("notes", key)
			if err != nil || string(v) != want {
				t.Fatalf("property 1b: notes/%s = %q, %v; want %q", key, v, err, want)
			}
		}
	}

	// All three servers end up back in the view and in agreement.
	v := c.WaitView(func(v common.View) bool { return len(v.Members()) == len(c.Names) }, 3*time.Second)
	if sameView && v.Num != viewAtCrash.Num {
		// Rare: a server's pings were delayed (pingLoop waits for the lock,
		// which a slow fsync can hold), so it was dropped and rejoined. The
		// checks above still hold; this run just took the new-view path.
		t.Logf("note: servers moved from view %d to %d, so this run did not stay in the same view",
			viewAtCrash.Num, v.Num)
	}
	idx := c.CheckSameState(v.Members(), 3*time.Second)
	c.CheckAppliedPrefix()
	t.Logf("view at crash %d, after restart %+v; %d appends per writer; servers agree at index %d",
		viewAtCrash.Num, v, len(writers[0].appends), idx)
}
