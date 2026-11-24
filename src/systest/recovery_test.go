package systest

import (
	"fmt"
	"testing"
	"time"

	"agentmem/client"
	"agentmem/common"
)

// === Property 10: recovery correctness ===
//
// A recovered server's state hash equals that of a server that never
// crashed, at the same log index. We check it both for a server rebuilt from
// its own disk (WAL, or snapshot plus WAL) and for one brought back up to
// date by rejoining, through log replay or through a snapshot.

// mixedWorkload runs n operations of every kind (Put, Append, CAS that win
// and lose) from several clients, so the state includes plain keys, lists
// and duplicate-table rows.
func mixedWorkload(t *testing.T, clerks []*client.Clerk, start, n int) {
	t.Helper()
	for i := start; i < start+n; i++ {
		ck := clerks[i%len(clerks)]
		var err error
		switch i % 4 {
		case 0, 1:
			_, err = ck.Put("notes", fmt.Sprintf("k%d", i%37), []byte(fmt.Sprint(i)))
		case 2:
			_, err = ck.Append("findings", fmt.Sprintf("f%d", i%5), []byte(fmt.Sprint(i)))
		case 3:
			_, _, err = ck.CAS("tasks", fmt.Sprintf("t%d", i%11), 0, []byte(ck.ID()))
		}
		if err != nil {
			t.Fatalf("op %d: %v", i, err)
		}
	}
}

func TestRecoveryCorrectness(t *testing.T) {
	cases := []struct {
		name         string
		missed       int  // writes the backup misses while down
		wantSnapshot bool // so it must rejoin through a snapshot
	}{
		{"rejoin by log replay", 200, false},
		{"rejoin by snapshot", 700, true},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := NewCluster(t, 3, int64(50+i))
			c.WaitServing(2 * time.Second)
			clerks := []*client.Clerk{c.Clerk("w1"), c.Clerk("w2"), c.Clerk("w3")}
			mixedWorkload(t, clerks, 0, 100)

			v := c.View()
			idx := c.CheckSameState(v.Members(), 2*time.Second)
			t.Logf("all three servers agree at index %d", idx)

			// Down for a while, then back through rejoining.
			b := v.Backups[0]
			c.Kill(b)
			c.WaitView(func(v common.View) bool { return !v.Has(b) }, 2*time.Second)
			mixedWorkload(t, clerks, 100, tc.missed)
			c.Restart(b)
			v = c.WaitRejoined(b, 3*time.Second)
			if got := c.Servers[b].Status().LogStart > 1; got != tc.wantSnapshot {
				t.Fatalf("%s rejoined with snapshot=%v; want %v", b, got, tc.wantSnapshot)
			}
			mixedWorkload(t, clerks, 100+tc.missed, 20)
			idx = c.CheckSameState(v.Members(), 2*time.Second)
			t.Logf("after rejoining, %s matches the others at index %d", b, idx)

			// Crash again and rebuild from its own disk only (WAL, or
			// snapshot plus WAL): it must match a server that never crashed
			// at the same index. No writes run, so that index stays put.
			c.Kill(b)
			c.Recover(b)
			idx = c.CheckSameState([]string{b, v.Primary}, 2*time.Second)
			t.Logf("rebuilt from disk, %s matches the coordinator at index %d", b, idx)
		})
	}
}
