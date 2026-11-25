package systest

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"agentmem/common"
	"agentmem/server"
)

// === Durability: WAL, checkpoints and restart recovery ===

// Each restart test runs twice: recovering from the WAL alone, and from a
// checkpoint (snapshot) plus the WAL entries after it.
var recoveryModes = []struct {
	name            string
	checkpointEvery uint64
}{
	{"wal-only", 0},
	{"checkpoint", 16},
}

// A backup is killed and restarted on the same disk. It must recover exactly
// the log it had acknowledged and the state it had applied.
func TestBackupRecoversFromWAL(t *testing.T) {
	for i, mode := range recoveryModes {
		t.Run(mode.name, func(t *testing.T) {
			c := NewClusterWithOptions(t, 3, int64(30+10*i), ClusterOptions{CheckpointEvery: mode.checkpointEvery})
			c.WaitServing(2 * time.Second)
			ck := c.Clerk("a1")
			for i := 1; i <= 40; i++ {
				if _, err := ck.Put("notes", fmt.Sprintf("k%d", i%7), []byte(fmt.Sprint(i))); err != nil {
					t.Fatalf("Put %d: %v", i, err)
				}
				if i%5 == 0 {
					if _, err := ck.Append("findings", "f", []byte(fmt.Sprint(i))); err != nil {
						t.Fatalf("Append %d: %v", i, err)
					}
				}
			}

			b := c.View().Backups[0]
			c.Kill(b)
			// What the backup held when it died; a killed server keeps its memory.
			before, st := c.Servers[b].AppliedEntries(), c.Servers[b].Status()
			if st.Applied == 0 {
				t.Fatalf("setup: %s applied nothing before the crash", b)
			}
			if mode.checkpointEvery > 0 && st.LogStart <= 1 {
				t.Fatalf("setup: %s never took a checkpoint: %+v", b, st)
			}

			// Inspect what the disk held before the server reconnects and rejoins.
			r := c.Recover(b)
			got, rst := r.AppliedEntries(), r.Status()
			if rst.LastIndex != st.LastIndex || rst.Applied != st.Applied || rst.LogStart != st.LogStart {
				t.Fatalf("restarted %s: %+v; had %+v", b, rst, st)
			}
			if !reflect.DeepEqual(got, before) {
				t.Fatalf("restarted %s applied %d entries; had %d, or they differ", b, len(got), len(before))
			}
			c.CheckAppliedPrefix()

			// The cluster kept going without it, and its recovered log is still a
			// prefix of the survivors' (checked again after more writes).
			if _, err := ck.Put("notes", "after", []byte("x")); err != nil {
				t.Fatalf("Put after restart: %v", err)
			}
			c.CheckAppliedPrefix()

			// Once started, it rejoins as a backup and catches up.
			c.Resume(b)
			v := c.WaitRejoined(b, 2*time.Second)
			if _, err := ck.Put("notes", "after-rejoin", []byte("y")); err != nil {
				t.Fatalf("Put after rejoin: %v", err)
			}
			c.CheckAppliedPrefix()
			c.CheckSameState(v.Members(), 2*time.Second)
		})
	}
}

// The coordinator is killed mid-stream and restarted after failover. Its
// recovered log may hold entries that never committed; it must still agree
// with the new coordinator on every index both have applied, and it must
// come back only as a backup (after catching up), never as coordinator.
func TestOldCoordinatorRecoversFromWAL(t *testing.T) {
	for i, mode := range recoveryModes {
		t.Run(mode.name, func(t *testing.T) {
			c := NewClusterWithOptions(t, 3, int64(31+10*i), ClusterOptions{CheckpointEvery: mode.checkpointEvery})
			c.WaitServing(2 * time.Second)
			old := c.View().Primary

			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				ck := c.Clerk("w")
				ck.Timeout = 3 * time.Second
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					ck.Put("notes", fmt.Sprintf("k%d", i%5), []byte(fmt.Sprint(i)))
				}
			}()
			time.Sleep(150 * time.Millisecond)
			// With checkpoints, kill it only once it has taken one, so it
			// recovers from snapshot + WAL (writes take a while to add up).
			deadline := time.Now().Add(5 * time.Second)
			for mode.checkpointEvery > 0 && c.Servers[old].Status().LogStart <= 1 {
				if time.Now().After(deadline) {
					t.Fatalf("setup: %s never took a checkpoint: %+v", old, c.Servers[old].Status())
				}
				time.Sleep(5 * time.Millisecond)
			}
			c.Kill(old)
			before := c.Servers[old].Status()

			// Inspect what the disk held before the server reconnects.
			r := c.Recover(old)
			if st := r.Status(); st.LastIndex != before.LastIndex || st.LogStart != before.LogStart || st.Role != "idle" {
				t.Fatalf("restarted %s: %+v; want last index %d, log start %d, idle", old, st, before.LastIndex, before.LogStart)
			}
			if st := r.Status(); st.Applied == 0 {
				t.Fatalf("restarted %s applied nothing", old)
			}
			c.Resume(old)
			close(stop)
			<-done

			c.WaitRejoined(old, 2*time.Second)
			if _, err := c.Clerk("after").Put("notes", "after", []byte("x")); err != nil {
				t.Fatalf("Put after restart: %v", err)
			}
			for _, v := range c.VM.History() {
				if v.Primary == old && v.Num > 1 {
					t.Fatalf("restarted %s became coordinator again: %+v", old, v)
				}
			}
			c.CheckAppliedPrefix()
		})
	}
}

// With every server checkpointing, a coordinator failover loses no
// acknowledged write (property 1): the new coordinator's state comes partly
// from its snapshot and partly from the log entries after it.
func TestFailoverWithCheckpoints(t *testing.T) {
	c := NewClusterWithOptions(t, 3, 50, ClusterOptions{CheckpointEvery: 8})
	c.WaitServing(2 * time.Second)
	ck := c.Clerk("a1")
	const n = 50
	for i := 1; i <= n; i++ {
		if _, err := ck.Put("tasks", fmt.Sprintf("t%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if _, err := ck.Append("findings", "f", []byte("one")); err != nil {
		t.Fatalf("Append: %v", err)
	}

	v0 := c.View()
	for _, b := range v0.Backups {
		if st := c.Servers[b].Status(); st.LogStart <= 1 {
			t.Fatalf("setup: backup %s never took a checkpoint: %+v", b, st)
		}
	}
	c.Kill(v0.Primary)
	c.WaitView(func(v common.View) bool { return v.Primary != v0.Primary }, 2*time.Second)

	reader := c.Clerk("reader")
	for i := 1; i <= n; i++ {
		got, _, err := reader.StrongGet("tasks", fmt.Sprintf("t%d", i))
		if err != nil || string(got) != fmt.Sprint(i) {
			t.Fatalf("property 1: t%d = %q, %v after failover; want %q", i, got, err, fmt.Sprint(i))
		}
	}
	kvs, err := reader.Scan("findings", "")
	if err != nil || len(kvs) != 1 || len(kvs[0].Items) != 1 {
		t.Fatalf("findings after failover: %+v, %v; want one list with one item", kvs, err)
	}
	c.CheckAppliedPrefix()
}

// A backup is down while the coordinator checkpoints past everything the
// backup holds. It is only a little behind (well under SnapshotLag), but the
// entries it needs are gone from the coordinator's log, so it must rejoin
// through a snapshot, and then hold the same state as everyone else.
func TestRejoinBySnapshotAfterCheckpoint(t *testing.T) {
	const every = 16
	c := NewClusterWithOptions(t, 3, 52, ClusterOptions{CheckpointEvery: every})
	c.WaitServing(2 * time.Second)
	ck := c.Clerk("a1")
	write := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			var err error
			if i%4 == 0 {
				_, err = ck.Append("findings", "f", []byte(fmt.Sprint(i)))
			} else {
				_, err = ck.Put("notes", fmt.Sprintf("k%d", i%7), []byte(fmt.Sprint(i)))
			}
			if err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
		}
	}
	write(0, 10)

	b := c.View().Backups[0]
	c.Kill(b)
	had := c.Servers[b].Status().LastIndex
	c.WaitView(func(v common.View) bool { return !v.Has(b) }, 2*time.Second)
	write(10, 10+3*every) // enough for the coordinator to checkpoint past `had`

	p := c.View().Primary
	if st := c.Servers[p].Status(); st.LogStart <= had+1 {
		t.Fatalf("setup: coordinator %s log starts at %d, not past %s's last index %d", p, st.LogStart, b, had)
	}
	if lag := c.Servers[p].Status().LastIndex - had; lag >= server.SnapshotLag {
		t.Fatalf("setup: %s is %d entries behind; want under SnapshotLag (%d) so only the checkpoint forces a snapshot", b, lag, server.SnapshotLag)
	}

	c.Restart(b)
	v := c.WaitRejoined(b, 3*time.Second)
	if st := c.Servers[b].Status(); st.LogStart <= had+1 {
		t.Fatalf("%s rejoined without a snapshot: %+v (had last index %d)", b, st, had)
	}
	write(10+3*every, 10+3*every+5)
	c.CheckAppliedPrefix()
	idx := c.CheckSameState(v.Members(), 2*time.Second)
	t.Logf("%s rejoined by snapshot and matches the others at index %d", b, idx)
}
