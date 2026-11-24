package systest

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

// === Durability: WAL and restart recovery ===

// A backup is killed and restarted on the same disk. It must recover exactly
// the log it had acknowledged and the state it had applied, from its WAL.
func TestBackupRecoversFromWAL(t *testing.T) {
	c := NewCluster(t, 3, 30)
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

	// Inspect what the WAL held before the server reconnects and rejoins.
	r := c.Recover(b)
	got, rst := r.AppliedEntries(), r.Status()
	if rst.LastIndex != st.LastIndex {
		t.Fatalf("restarted %s has last index %d; had %d", b, rst.LastIndex, st.LastIndex)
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
	c.WaitRejoined(b, 2*time.Second)
	if _, err := ck.Put("notes", "after-rejoin", []byte("y")); err != nil {
		t.Fatalf("Put after rejoin: %v", err)
	}
	c.CheckAppliedPrefix()
}

// The coordinator is killed mid-stream and restarted after failover. Its
// recovered log may hold entries that never committed; it must still agree
// with the new coordinator on every index both have applied, and it must
// come back only as a backup (after catching up), never as coordinator.
func TestOldCoordinatorRecoversFromWAL(t *testing.T) {
	c := NewCluster(t, 3, 31)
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
	time.Sleep(100 * time.Millisecond)
	c.Kill(old)
	before := c.Servers[old].Status()

	// Inspect what the WAL held before the server reconnects.
	r := c.Recover(old)
	if st := r.Status(); st.LastIndex != before.LastIndex || st.Role != "idle" {
		t.Fatalf("restarted %s: %+v; want last index %d and idle", old, st, before.LastIndex)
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
}
