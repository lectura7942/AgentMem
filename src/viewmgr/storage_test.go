package viewmgr

import (
	"reflect"
	"testing"
	"time"

	"agentmem/common"
)

func newPersistent(t *testing.T, dir string, servers ...string) *ViewManager {
	t.Helper()
	vm, err := NewWithOptions(servers, common.DefaultTiming(), Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	return vm
}

// A view manager that crashes and restarts continues from its last view,
// and keeps numbering from there instead of starting over at view 1.
func TestViewSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	vm := newPersistent(t, dir, "s1", "s2", "s3")
	vm.Start()
	stop := make(chan struct{})
	keepAlive(vm, stop, nil, "s1", "s2") // s3 silent
	before := waitView(t, vm, 2)
	close(stop)
	vm.Kill()

	vm2 := newPersistent(t, dir, "ignored")
	defer vm2.Kill()
	if got := vm2.CurrentView(); !reflect.DeepEqual(got, before) {
		t.Fatalf("after restart view = %+v; want %+v", got, before)
	}

	vm2.Start()
	stop2 := make(chan struct{})
	defer close(stop2)
	keepAlive(vm2, stop2, nil, "s1") // now s2 goes silent too
	after := waitView(t, vm2, 3)
	if after.Num != 3 || after.Primary != "s1" || len(after.Backups) != 0 {
		t.Fatalf("next view after restart = %+v; want view 3 {s1, []}", after)
	}
}

// A view saved by the restarted view manager is the one a further restart sees.
func TestEveryViewIsSavedBeforeUse(t *testing.T) {
	dir := t.TempDir()
	vm := newPersistent(t, dir, "s1", "s2")
	if v, ok, err := loadView(dir); err != nil || !ok || v.Num != 1 {
		t.Fatalf("view 1 not saved at start: %+v %v %v", v, ok, err)
	}
	var r common.PingReply
	vm.Ping(&common.PingArgs{Server: "s9"}, &r) // a new server
	vm.tick()                                   // adds it as joining: view 2
	cur := vm.CurrentView()
	saved, _, _ := loadView(dir)
	if cur.Num != 2 || !reflect.DeepEqual(saved, cur) {
		t.Fatalf("current %+v, saved %+v; want the same view 2", cur, saved)
	}
}

// Right after a restart, servers get a grace period: the view manager must
// not declare everyone dead before they have had a chance to ping.
func TestRestartGivesGracePeriod(t *testing.T) {
	dir := t.TempDir()
	newPersistent(t, dir, "s1", "s2", "s3").Kill()
	time.Sleep(3 * common.DefaultTiming().DeadTimeout) // down for a while

	vm := newPersistent(t, dir)
	vm.Start()
	defer vm.Kill()
	stop := make(chan struct{})
	defer close(stop)
	keepAlive(vm, stop, nil, "s1", "s2", "s3")
	time.Sleep(200 * time.Millisecond)
	if v := vm.CurrentView(); v.Num != 1 {
		t.Fatalf("view changed right after restart with everyone alive: %+v", v)
	}
}
