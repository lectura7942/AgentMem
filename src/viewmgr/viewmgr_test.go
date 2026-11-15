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

func TestRemovedServerNeverRejoins(t *testing.T) {
	vm := New([]string{"s1", "s2", "s3"}, common.DefaultTiming())
	vm.Start()
	defer vm.Kill()
	stop := make(chan struct{})
	defer close(stop)
	keepAlive(vm, stop, nil, "s1", "s2")
	waitView(t, vm, 2)
	stop2 := make(chan struct{})
	defer close(stop2)
	keepAlive(vm, stop2, nil, "s3") // s3 comes back
	time.Sleep(200 * time.Millisecond)
	if v := vm.CurrentView(); v.Num != 2 || v.IsBackup("s3") {
		t.Fatalf("s3 rejoined without state transfer: %+v", v)
	}
}
