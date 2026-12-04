package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/IDisposable/docker-wyze-bridge/internal/gwell/upstream/gwell"
)

type fakeWorkers struct {
	mu      sync.Mutex
	starts  map[string]int
	stopped map[string]bool
}

func newFakeWorkers() *fakeWorkers {
	return &fakeWorkers{starts: map[string]int{}, stopped: map[string]bool{}}
}

func (f *fakeWorkers) run(id string, stop <-chan struct{}) {
	f.mu.Lock()
	f.starts[id]++
	f.mu.Unlock()
	<-stop
	f.mu.Lock()
	f.stopped[id] = true
	f.mu.Unlock()
}

func (f *fakeWorkers) snapshot() (map[string]int, map[string]bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := map[string]int{}
	for k, v := range f.starts {
		s[k] = v
	}
	st := map[string]bool{}
	for k, v := range f.stopped {
		st[k] = v
	}
	return s, st
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCameraAddedAfterStartGetsAWorker(t *testing.T) {
	f := newFakeWorkers()
	set := newCameraSet(f.run)
	defer set.stopAll()

	set.reconcile([]string{"GW_GC1_A", "GW_GC1_B"})
	added, removed := set.reconcile([]string{"GW_GC1_A", "GW_GC1_B", "GW_GC1_NEW"})

	if !reflect.DeepEqual(added, []string{"GW_GC1_NEW"}) || removed != nil {
		t.Fatalf("added=%v removed=%v", added, removed)
	}
	eventually(t, "worker for the new camera", func() bool {
		s, _ := f.snapshot()
		return s["GW_GC1_NEW"] == 1
	})
	s, st := f.snapshot()
	if s["GW_GC1_A"] != 1 || s["GW_GC1_B"] != 1 || st["GW_GC1_A"] || st["GW_GC1_B"] {
		t.Fatalf("running workers restarted or stopped: starts=%v stopped=%v", s, st)
	}
	if got := set.ids(); !reflect.DeepEqual(got, []string{"GW_GC1_A", "GW_GC1_B", "GW_GC1_NEW"}) {
		t.Fatalf("ids = %v", got)
	}
}

func TestCameraRemovedStopsOnlyItsWorkerAfterTwoPolls(t *testing.T) {
	f := newFakeWorkers()
	set := newCameraSet(f.run)
	defer set.stopAll()

	set.reconcile([]string{"GW_GC1_A", "GW_GC1_GONE"})
	eventually(t, "both workers", func() bool {
		s, _ := f.snapshot()
		return s["GW_GC1_A"] == 1 && s["GW_GC1_GONE"] == 1
	})

	if _, removed := set.reconcile([]string{"GW_GC1_A"}); removed != nil {
		t.Fatalf("one missed poll removed %v", removed)
	}
	_, removed := set.reconcile([]string{"GW_GC1_A"})
	if !reflect.DeepEqual(removed, []string{"GW_GC1_GONE"}) {
		t.Fatalf("removed = %v", removed)
	}
	eventually(t, "worker of the removed camera stops", func() bool {
		_, st := f.snapshot()
		return st["GW_GC1_GONE"]
	})
	s, st := f.snapshot()
	if st["GW_GC1_A"] || s["GW_GC1_A"] != 1 {
		t.Fatalf("listed camera touched: starts=%v stopped=%v", s, st)
	}
	if got := set.ids(); !reflect.DeepEqual(got, []string{"GW_GC1_A"}) {
		t.Fatalf("ids = %v", got)
	}
}

func TestCameraBackInTheListResetsItsMisses(t *testing.T) {
	f := newFakeWorkers()
	set := newCameraSet(f.run)
	defer set.stopAll()

	set.reconcile([]string{"GW_GC1_A", "GW_GC1_B"})
	set.reconcile([]string{"GW_GC1_A"})
	set.reconcile([]string{"GW_GC1_A", "GW_GC1_B"})
	if _, removed := set.reconcile([]string{"GW_GC1_A"}); removed != nil {
		t.Fatalf("misses not reset: removed %v", removed)
	}
}

func TestEmptyCameraListChangesNothing(t *testing.T) {
	f := newFakeWorkers()
	set := newCameraSet(f.run)
	defer set.stopAll()

	set.reconcile([]string{"GW_GC1_A"})
	for i := 0; i < 3; i++ {
		if added, removed := set.reconcile(nil); added != nil || removed != nil {
			t.Fatalf("empty list: added=%v removed=%v", added, removed)
		}
	}
	if got := set.ids(); !reflect.DeepEqual(got, []string{"GW_GC1_A"}) {
		t.Fatalf("ids = %v", got)
	}
}

func TestStopAllStopsEveryWorkerAndEndsReconcile(t *testing.T) {
	f := newFakeWorkers()
	set := newCameraSet(f.run)
	set.reconcile([]string{"GW_GC1_A", "GW_GC1_B"})
	set.stopAll()
	_, st := f.snapshot()
	if !st["GW_GC1_A"] || !st["GW_GC1_B"] {
		t.Fatalf("stopped = %v", st)
	}
	if added, _ := set.reconcile([]string{"GW_GC1_C"}); added != nil {
		t.Fatalf("reconcile after stopAll added %v", added)
	}
}

func TestWatchCamerasPicksUpANewCameraAndSurvivesErrors(t *testing.T) {
	f := newFakeWorkers()
	set := newCameraSet(f.run)
	defer set.stopAll()
	set.reconcile([]string{"GW_GC1_A"})

	var mu sync.Mutex
	answers := []struct {
		ids []string
		err error
	}{
		{nil, errors.New("shim down")},
		{[]string{"GW_GC1_A", "GW_GC1_NEW"}, nil},
	}
	list := func() ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(answers) == 0 {
			return []string{"GW_GC1_A", "GW_GC1_NEW"}, nil
		}
		a := answers[0]
		answers = answers[1:]
		return a.ids, a.err
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { watchCameras(list, set, 5*time.Millisecond, stop); close(done) }()

	eventually(t, "worker for the new camera", func() bool {
		s, _ := f.snapshot()
		return s["GW_GC1_NEW"] == 1
	})
	close(stop)
	<-done
	if s, st := f.snapshot(); s["GW_GC1_A"] != 1 || st["GW_GC1_A"] {
		t.Fatalf("running camera touched: starts=%v stopped=%v", s, st)
	}
}

func TestUnregisteredStreamAnswersNotFound(t *testing.T) {
	h := newDemandHub()
	h.register("GW_GC1_A", "office")
	h.register("GW_GC1_B", "garage")
	h.unregister("GW_GC1_OTHER", "office")
	h.unregister("GW_GC1_B", "garage")
	srv := httptest.NewServer(h.handler(true))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/demand/garage")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("removed stream: %d", resp.StatusCode)
	}
	if got := h.health(); len(got) != 1 || got[0].Stream != "office" {
		t.Fatalf("health = %+v", got)
	}
}

func TestHasDeviceMatchesTheP2PName(t *testing.T) {
	devs := []gwell.DeviceInfo{{Name: "GW_GC1_A"}, {Name: "GW_GC1_B"}}
	if !hasDevice(devs, "GW_GC1_B") {
		t.Fatal("listed camera not found")
	}
	if hasDevice(devs, "GW_GC1_NEW") || hasDevice(nil, "GW_GC1_A") {
		t.Fatal("unlisted camera found")
	}
}
