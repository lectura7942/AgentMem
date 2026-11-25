package systest

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/transport"
)

// === Exactly-once (property 8) ===

// On a network that drops replies and duplicates requests, the clerk retries every lost reply with the same Seq.
// Each Put must still be applied exactly once: the i-th Put returns version i, and the key ends at version N
func TestExactlyOncePutLossy(t *testing.T) {
	c := NewCluster(t, 3, 6)
	c.WaitServing(2 * time.Second)
	ck := c.Clerk("a1")
	const n = 30

	c.Net.SetFaults(transport.Faults{DropReply: 0.3, Duplicate: 0.3})
	for i := 1; i <= n; i++ {
		v, err := ck.Put("notes", "budget", []byte(fmt.Sprint(i)))
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
		// A retry of an already applied Put must return the original version, not apply again
		if v != uint64(i) {
			t.Fatalf("property 8: Put %d returned version %d; want %d", i, v, i)
		}
	}
	c.Net.SetFaults(transport.Faults{})

	val, ver, err := ck.StrongGet("notes", "budget")
	if err != nil || ver != n || string(val) != fmt.Sprint(n) {
		t.Fatalf("property 8: key is %q at version %d (%v); want %q at version %d", val, ver, err, fmt.Sprint(n), n)
	}
	c.CheckAppliedPrefix()
}

// A write reaches the backups but its reply is lost, then the coordinator crashes.
// The clerk's retry reaches the new coordinator, which already has the write in its log.
// The retry must return the original result instead of applying the write a second time
func TestExactlyOnceAcrossFailover(t *testing.T) {
	// storedValue reads t1 as a plain key
	storedValue := func(ck *client.Clerk) (string, uint64, error) {
		val, ver, err := ck.StrongGet("tasks", "t1")
		return string(val), ver, err
	}
	tests := []struct {
		name string
		// op runs the write that loses its reply; it returns the version the clerk was told and whether the write was reported applied
		op func(ck *client.Clerk) (uint64, bool, error)
		// stored returns t1's contents and version after the write
		stored func(ck *client.Clerk) (string, uint64, error)
	}{
		{name: "Put", stored: storedValue, op: func(ck *client.Clerk) (uint64, bool, error) {
			v, err := ck.Put("tasks", "t1", []byte("a1"))
			return v, err == nil, err
		}},
		{name: "CAS", stored: storedValue, op: func(ck *client.Clerk) (uint64, bool, error) {
			// Without exactly-once, the retry sees version 1 (its own write) and reports a lost claim
			swapped, v, err := ck.CAS("tasks", "t1", 0, []byte("a1"))
			return v, swapped, err
		}},
		{name: "Append", op: func(ck *client.Clerk) (uint64, bool, error) {
			// Without exactly-once, the retry adds a second copy and returns index 2
			idx, err := ck.Append("tasks", "t1", []byte("a1"))
			return idx, err == nil, err
		}, stored: func(ck *client.Clerk) (string, uint64, error) {
			kvs, err := ck.Scan("tasks", "t1")
			if err != nil || len(kvs) != 1 {
				return "", 0, fmt.Errorf("scan returned %d keys (%v)", len(kvs), err)
			}
			// Joined, so a duplicated item shows up as "a1,a1"
			return string(bytes.Join(kvs[0].Items, []byte(","))), kvs[0].Version, nil
		}},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewCluster(t, 3, int64(10+i))
			c.WaitServing(2 * time.Second)
			ck := c.Clerk("a1")
			// The clerk must know the coordinator before replies are lost, or it never sends the write at all
			if _, err := ck.Put("_", "warmup", []byte("x")); err != nil {
				t.Fatalf("warm-up Put: %v", err)
			}
			v0 := c.View()
			old := v0.Primary
			backup := v0.Backups[0]
			before := c.Servers[backup].Status().LastIndex

			// Every reply is lost, but every request still runs: the coordinator logs the write and sends it to the backups,
			// and the backups append it. The coordinator never hears their acks, so it can't commit or reply
			c.Net.SetFaults(transport.Faults{DropReply: 1})
			type result struct {
				version uint64
				applied bool
				err     error
			}
			done := make(chan result, 1)
			go func() {
				v, applied, err := tc.op(ck)
				done <- result{v, applied, err}
			}()

			time.Sleep(100 * time.Millisecond) // Let the write reach the backups' logs
			// Check the scenario really happened, so the test can't pass just because the write was never sent
			if after := c.Servers[backup].Status().LastIndex; after <= before {
				t.Fatalf("setup: the write never reached %s's log (last index %d, was %d)", backup, after, before)
			}
			c.Kill(old)
			c.Net.SetFaults(transport.Faults{})

			r := <-done
			if r.err != nil {
				t.Fatalf("%s across failover: %v", tc.name, r.err)
			}
			if v := c.View(); v.Primary == old {
				t.Fatalf("%s finished but %s is still coordinator", tc.name, old)
			}
			if !r.applied || r.version != 1 {
				t.Fatalf("property 8: %s reported applied=%v version=%d; want applied=true version=1", tc.name, r.applied, r.version)
			}
			val, ver, err := tc.stored(ck)
			if err != nil || ver != 1 || val != "a1" {
				t.Fatalf("property 8: t1 is %q at version %d (%v); want \"a1\" at version 1 (applied once)", val, ver, err)
			}
			c.CheckAppliedPrefix()
		})
	}
}

// On a lossy network, each Append must add its item exactly once: the i-th Append returns index i,
// and the list ends with items 1..N in order, with no duplicates
func TestExactlyOnceAppendLossy(t *testing.T) {
	c := NewCluster(t, 3, 7)
	c.WaitServing(2 * time.Second)
	ck := c.Clerk("w1")
	const n = 30

	c.Net.SetFaults(transport.Faults{DropReply: 0.3, Duplicate: 0.3})
	for i := 1; i <= n; i++ {
		idx, err := ck.Append("findings", "t1", []byte(fmt.Sprint(i)))
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if idx != uint64(i) {
			t.Fatalf("property 8: Append %d returned index %d; want %d", i, idx, i)
		}
	}
	c.Net.SetFaults(transport.Faults{})

	kvs, err := ck.Scan("findings", "t1")
	if err != nil || len(kvs) != 1 {
		t.Fatalf("Scan: %d keys (%v); want 1", len(kvs), err)
	}
	items := kvs[0].Items
	if len(items) != n || kvs[0].Version != n {
		t.Fatalf("property 8: list has %d items at version %d; want %d", len(items), kvs[0].Version, n)
	}
	for i, it := range items {
		if string(it) != fmt.Sprint(i+1) {
			t.Fatalf("property 8: item %d is %q; want %q", i+1, it, fmt.Sprint(i+1))
		}
	}
	c.CheckAppliedPrefix()
}

// Append and Scan semantics: lists keep append order, Scan filters by namespace and prefix and
// sorts by key, and a key can't be used as both a list and a plain value
func TestAppendScan(t *testing.T) {
	c := NewCluster(t, 3, 8)
	c.WaitServing(2 * time.Second)
	w1, w2 := c.Clerk("w1"), c.Clerk("w2")

	mustAppend := func(ck *client.Clerk, key, val string, want uint64) {
		t.Helper()
		if idx, err := ck.Append("findings", key, []byte(val)); err != nil || idx != want {
			t.Fatalf("Append(%s, %q) = %d, %v; want %d", key, val, idx, err, want)
		}
	}
	mustAppend(w1, "t1", "cpu", 1)
	mustAppend(w2, "t1", "gpu", 2) // a second client appends to the same list
	mustAppend(w1, "t1", "ram", 3)
	mustAppend(w2, "t2", "price", 1)
	if _, err := w1.Put("findings", "summary", []byte("done")); err != nil {
		t.Fatalf("Put summary: %v", err)
	}
	if _, err := w1.Put("notes", "t1", []byte("other namespace")); err != nil {
		t.Fatalf("Put notes/t1: %v", err)
	}

	// Prefix "t" matches t1 and t2 but not summary, and nothing from notes
	kvs, err := w1.Scan("findings", "t")
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(kvs) != 2 || kvs[0].Key != "t1" || kvs[1].Key != "t2" {
		t.Fatalf("Scan(findings, t) returned %+v; want keys [t1 t2]", kvs)
	}
	if got := string(bytes.Join(kvs[0].Items, []byte(","))); !kvs[0].IsList || got != "cpu,gpu,ram" || kvs[0].Version != 3 {
		t.Fatalf("t1 = %q (list=%v, version %d); want \"cpu,gpu,ram\" at version 3", got, kvs[0].IsList, kvs[0].Version)
	}

	// An empty prefix returns the whole namespace, plain keys included
	all, err := w1.Scan("findings", "")
	if err != nil || len(all) != 3 || all[0].Key != "summary" || all[0].IsList || string(all[0].Value) != "done" {
		t.Fatalf("Scan(findings, \"\") = %+v, %v; want summary (plain \"done\"), t1, t2", all, err)
	}
	if none, err := w1.Scan("findings", "zzz"); err != nil || len(none) != 0 {
		t.Fatalf("Scan with no match = %+v, %v; want empty", none, err)
	}

	// A list can't be read or overwritten as a plain value, and a plain key can't be appended to
	if _, _, err := w1.StrongGet("findings", "t1"); !errors.Is(err, client.ErrWrongType) {
		t.Fatalf("StrongGet on a list: %v; want ErrWrongType", err)
	}
	if _, err := w1.Put("findings", "t1", []byte("x")); !errors.Is(err, client.ErrWrongType) {
		t.Fatalf("Put on a list: %v; want ErrWrongType", err)
	}
	if _, _, err := w1.CAS("findings", "t1", 3, []byte("x")); !errors.Is(err, client.ErrWrongType) {
		t.Fatalf("CAS on a list: %v; want ErrWrongType", err)
	}
	if _, err := w1.Append("findings", "summary", []byte("x")); !errors.Is(err, client.ErrWrongType) {
		t.Fatalf("Append on a plain key: %v; want ErrWrongType", err)
	}
	// The refused writes changed nothing
	if kvs, _ := w1.Scan("findings", "t1"); len(kvs) != 1 || len(kvs[0].Items) != 3 {
		t.Fatalf("t1 changed after refused writes: %+v", kvs)
	}
	c.CheckAppliedPrefix()
}
