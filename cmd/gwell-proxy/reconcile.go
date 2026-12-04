package main

import (
	"log"
	"sort"
	"sync"
	"time"
)

// removeAfterMisses is how many polls in a row a camera must be absent
// from the bridge's list before its worker stops. One bad answer from
// the Wyze cloud must not cut a viewer off.
const removeAfterMisses = 2

// cameraSet keeps one stream worker per Gwell camera the bridge lists.
//
// The bridge rediscovers cameras every 30 minutes. Without this set the
// proxy registered workers only for the cameras listed when it started,
// so a camera added to the Wyze account later never got a live route
// until a restart (MR-3039). reconcile starts a worker for each new
// camera and stops the worker of a camera that left the account. It
// never touches the worker of a camera that stays listed, so a running
// stream is not interrupted.
type cameraSet struct {
	mu      sync.Mutex
	start   func(cameraID string, stop <-chan struct{})
	wg      sync.WaitGroup
	running map[string]*cameraWorker
	closed  bool
}

type cameraWorker struct {
	stop   chan struct{}
	misses int
}

func newCameraSet(start func(cameraID string, stop <-chan struct{})) *cameraSet {
	return &cameraSet{start: start, running: map[string]*cameraWorker{}}
}

// reconcile brings the running workers in line with ids, the current
// camera list of the bridge. An empty list changes nothing: the bridge
// answers empty while its discovery runs or fails.
func (s *cameraSet) reconcile(ids []string) (added, removed []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || len(ids) == 0 {
		return nil, nil
	}
	listed := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id == "" || listed[id] {
			continue
		}
		listed[id] = true
		if w, ok := s.running[id]; ok {
			w.misses = 0
			continue
		}
		w := &cameraWorker{stop: make(chan struct{})}
		s.running[id] = w
		added = append(added, id)
		s.wg.Add(1)
		go func(id string, stop <-chan struct{}) {
			defer s.wg.Done()
			s.start(id, stop)
		}(id, w.stop)
	}
	for id, w := range s.running {
		if listed[id] {
			continue
		}
		w.misses++
		if w.misses < removeAfterMisses {
			continue
		}
		close(w.stop)
		delete(s.running, id)
		removed = append(removed, id)
	}
	sort.Strings(added)
	sort.Strings(removed)
	return added, removed
}

// ids returns the cameras that have a worker.
func (s *cameraSet) ids() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.running))
	for id := range s.running {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// stopAll stops every worker and waits for them. reconcile does nothing
// after it.
func (s *cameraSet) stopAll() {
	s.mu.Lock()
	s.closed = true
	for id, w := range s.running {
		close(w.stop)
		delete(s.running, id)
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// watchCameras polls the bridge's camera list every interval and
// reconciles set with it until stop closes.
func watchCameras(list func() ([]string, error), set *cameraSet, interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		ids, err := list()
		if err != nil {
			log.Printf("[main] camera list refresh: %v (keeping %d camera(s))", err, len(set.ids()))
			continue
		}
		added, removed := set.reconcile(ids)
		if len(added) > 0 {
			log.Printf("[main] camera(s) added after start: %v", added)
		}
		if len(removed) > 0 {
			log.Printf("[main] camera(s) removed: %v", removed)
		}
	}
}
