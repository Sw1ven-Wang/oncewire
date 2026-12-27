package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestInternalProbeStates(t *testing.T) {
	old := globals.lifecycle
	t.Cleanup(func() { globals.lifecycle = old })
	globals.lifecycle = nil
	probe := func(m http.Handler, path string) int {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w.Code
	}
	if probe(metricsHandler(), "/live") != 404 {
		t.Fatal("probes enabled by default")
	}
	l := &nodeLifecycle{probes: true}
	globals.lifecycle = l
	m := metricsHandler()
	check := func(start, ready int) {
		t.Helper()
		for path, want := range map[string]int{"/startup": start, "/live": 200, "/ready": ready} {
			if code := probe(m, path); code != want {
				t.Fatalf("%s got %d, want %d", path, code, want)
			}
		}
	}
	check(503, 503)
	c, _ := testCluster(t)
	l.started.Store(true)
	l.sample(c, true, time.Now())
	check(200, 503)
	serving(c)
	l.sample(c, true, time.Now())
	check(200, 200)
	c.fence()
	l.sample(c, true, time.Now())
	check(200, 200) // absorb a short ownership change
	l.sample(c, true, time.Now().Add(-5*time.Second))
	if l.canServe(time.Now().Add(6 * time.Second)) {
		t.Fatal("stale healthy sample")
	}
	c.lease.unloaded(c.lease.fenceWant.Load())
	l.sample(c, true, time.Now().Add(-5*time.Second))
	check(200, 503)
	l.sample(c, true, time.Now())
	l.sample(c, false, time.Now())
	check(200, 200)
	l.sample(c, false, time.Now().Add(6*time.Second))
	if l.canServe(time.Now().Add(6 * time.Second)) {
		t.Fatal("database outage ignored")
	}
	l.sample(c, true, time.Now())
	check(200, 200)
	l.draining.Store(true)
	check(200, 503)
}

func TestDrainHTTPAdmission(t *testing.T) {
	l := &nodeLifecycle{drain: true}
	h := l.guard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	check := func(upgrade bool, status int) {
		t.Helper()
		req := httptest.NewRequest("POST", "/v0/file/chunked/", nil)
		if upgrade {
			req = httptest.NewRequest("GET", "/v0/channels", nil)
			req.Header.Set("Connection", "keep-alive, Upgrade")
			req.Header.Set("Upgrade", "websocket")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != status {
			t.Errorf("upgrade=%v status=%d, want %d", upgrade, w.Code, status)
		}
	}
	check(true, 204)
	c, _ := testCluster(t)
	serving(c)
	check(true, 204)
	c.fence()
	check(true, 503) // the first hi frame would be rejected
	check(false, 204)
	l.draining.Store(true)
	check(true, 503)
	check(false, 204)
	l.removed.Store(true)
	check(false, 503)
}
