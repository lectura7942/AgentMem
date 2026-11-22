package systest

import (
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
	tests := []struct {
		name string
		// op runs the write that loses its reply; it returns the version the clerk was told and whether the write was reported applied
		op func(ck *client.Clerk) (uint64, bool, error)
	}{
		{name: "Put", op: func(ck *client.Clerk) (uint64, bool, error) {
			v, err := ck.Put("tasks", "t1", []byte("a1"))
			return v, err == nil, err
		}},
		{name: "CAS", op: func(ck *client.Clerk) (uint64, bool, error) {
			// Without exactly-once, the retry sees version 1 (its own write) and reports a lost claim
			swapped, v, err := ck.CAS("tasks", "t1", 0, []byte("a1"))
			return v, swapped, err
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
			val, ver, err := ck.StrongGet("tasks", "t1")
			if err != nil || ver != 1 || string(val) != "a1" {
				t.Fatalf("property 8: t1 is %q at version %d (%v); want \"a1\" at version 1 (applied once)", val, ver, err)
			}
			c.CheckAppliedPrefix()
		})
	}
}
