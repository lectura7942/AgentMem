package viewmgr

import (
	"testing"
	"time"

	"agentmem/common"
)

func ping(vm *ViewManager, s string, last uint64) common.View {
	var r common.PingReply
	vm.Ping(&common.PingArgs{Server: s, LastIndex: last}, &r)
	return r.View
}

// keepAlive pings the given servers until stop is closed.
func keepAlive(vm *ViewManager, stop chan struct{}, last map[string]uint64, servers ...string) {
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, s := range servers {
				ping(vm, s, last[s])
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
}

func waitView(t *testing.T, vm *ViewManager, num uint64) common.View {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if v := vm.CurrentView(); v.Num >= num {
			return v
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("view %d never arrived; at %+v", num, vm.CurrentView())
	return common.View{}
}

func TestInitialView(t *testing.T) {
	vm := New([]string{"s1", "s2", "s3"}, common.DefaultTiming())
	v := ping(vm, "s2", 0)
	if v.Num != 1 || v.Primary != "s1" || len(v.Backups) != 2 {
		t.Fatalf("bad initial view %+v", v)
	}
}

func TestStableWhileAllPing(t *testing.T) {
	vm := New([]string{"s1", "s2", "s3"}, common.DefaultTiming())
	vm.Start()
	defer vm.Kill()
	stop := make(chan struct{})
	defer close(stop)
	keepAlive(vm, stop, nil, "s1", "s2", "s3")
	time.Sleep(400 * time.Millisecond)
	if v := vm.CurrentView(); v.Num != 1 {
		t.Fatalf("view changed with no failures: %+v", v)
	}
}

func TestBackupFailureKeepsPrimary(t *testing.T) {
	vm := New([]string{"s1", "s2", "s3"}, common.DefaultTiming())
	vm.Start()
	defer vm.Kill()
	stop := make(chan struct{})
	defer close(stop)
	keepAlive(vm, stop, nil, "s1", "s2") // s3 silent
	v := waitView(t, vm, 2)
	if v.Primary != "s1" || len(v.Backups) != 1 || v.Backups[0] != "s2" {
		t.Fatalf("want {s1, [s2]}, got %+v", v)
	}
}

func TestPrimaryFailurePromotesLongestLog(t *testing.T) {
	vm := New([]string{"s1", "s2", "s3"}, common.DefaultTiming())
	vm.Start()
	defer vm.Kill()
	stop := make(chan struct{})
	defer close(stop)
	keepAlive(vm, stop, map[string]uint64{"s2": 5, "s3": 7}, "s2", "s3") // s1 silent
	v := waitView(t, vm, 2)
	if v.Primary != "s3" || len(v.Backups) != 1 || v.Backups[0] != "s2" {
		t.Fatalf("want {s3, [s2]}, got %+v", v)
	}
}

func TestNoLiveBackupStaysInView(t *testing.T) {
	vm := New([]string{"s1", "s2"}, common.DefaultTiming())
	vm.Start()
	defer vm.Kill()
	time.Sleep(300 * time.Millisecond) // nobody pings
	if v := vm.CurrentView(); v.Num != 1 || v.Primary != "s1" {
		t.Fatalf("view changed with no live successor: %+v", v)
	}
}

// s3 is dropped, then comes back: it must rejoin as joining, never straight
// back as a backup.
func rejoinS3(t *testing.T) (*ViewManager, common.View) {
	t.Helper()
	vm := New([]string{"s1", "s2", "s3"}, common.DefaultTiming())
	vm.Start()
	t.Cleanup(vm.Kill)
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	keepAlive(vm, stop, nil, "s1", "s2")
	waitView(t, vm, 2)
	stop2 := make(chan struct{})
	t.Cleanup(func() { close(stop2) })
	keepAlive(vm, stop2, nil, "s3") // s3 comes back
	v := waitView(t, vm, 3)
	return vm, v
}

func TestRestartedServerRejoinsAsJoining(t *testing.T) {
	vm, v := rejoinS3(t)
	if v.Primary != "s1" || v.IsBackup("s3") || !v.IsJoining("s3") {
		t.Fatalf("want s3 joining, not a backup: %+v", v)
	}
	time.Sleep(200 * time.Millisecond)
	if v := vm.CurrentView(); v.Num != 3 || v.IsBackup("s3") {
		t.Fatalf("s3 became a backup without a caught-up report: %+v", v)
	}
}

func TestCaughtUpJoinerBecomesBackup(t *testing.T) {
	vm, v := rejoinS3(t)

	// Only the coordinator, in the current view, can report a joiner.
	var r common.PingReply
	vm.Ping(&common.PingArgs{Server: "s2", ViewNum: v.Num, CaughtUp: []string{"s3"}}, &r)
	vm.Ping(&common.PingArgs{Server: "s1", ViewNum: v.Num - 1, CaughtUp: []string{"s3"}}, &r)
	if got := vm.CurrentView(); got.Num != v.Num {
		t.Fatalf("report from a backup or an old view changed the view: %+v", got)
	}

	vm.Ping(&common.PingArgs{Server: "s1", ViewNum: v.Num, CaughtUp: []string{"s3"}}, &r)
	got := vm.CurrentView()
	if got.Num != v.Num+1 || !got.IsBackup("s3") || got.IsJoining("s3") || r.View.Num != got.Num {
		t.Fatalf("want s3 moved to backups in view %d: %+v (reply %+v)", v.Num+1, got, r.View)
	}
}

func TestJoinerIsNeverPromoted(t *testing.T) {
	vm, _ := rejoinS3(t)
	// Now only s3 keeps pinging: s1 and s2 go silent. s3 holds no
	// guarantees, so the view manager must not make it coordinator.
	vm.mu.Lock()
	vm.lastPing["s1"] = time.Now().Add(-time.Hour)
	vm.lastPing["s2"] = time.Now().Add(-time.Hour)
	vm.mu.Unlock()
	time.Sleep(200 * time.Millisecond)
	for _, v := range vm.History() {
		if v.Primary == "s3" {
			t.Fatalf("joining server s3 was promoted: %+v", v)
		}
	}
}

func TestDeadJoinerIsRemoved(t *testing.T) {
	vm := New([]string{"s1", "s2"}, common.DefaultTiming())
	vm.Start()
	defer vm.Kill()
	stop := make(chan struct{})
	defer close(stop)
	keepAlive(vm, stop, nil, "s1", "s2")
	ping(vm, "s9", 0) // a new server shows up once, then goes silent
	v := waitView(t, vm, 2)
	if !v.IsJoining("s9") {
		t.Fatalf("want s9 joining: %+v", v)
	}
	v = waitView(t, vm, 3)
	if v.Has("s9") {
		t.Fatalf("silent joiner s9 not removed: %+v", v)
	}
}
