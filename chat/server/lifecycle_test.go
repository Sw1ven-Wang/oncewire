package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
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

func upgradeStatus(ctx context.Context, h http.Handler) int {
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v0/channels", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w.Code
}

func TestUpgradeDuringRingChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := testCluster(t)
		serving(c)
		start := time.Now()
		adopted := start.Add(125*time.Millisecond - clusterLease)
		c.lease.adopted.Store(&adopted)
		next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(204)
		})
		ctx := t.Context()
		if upgradeStatus(ctx, (&nodeLifecycle{}).guard(next)) != 204 || !c.isPartitioned() {
			t.Fatal("unexpected default behavior")
		}
		h := (&nodeLifecycle{drain: true}).guard(next)
		result := make(chan int, 1)
		go func() { result <- upgradeStatus(ctx, h) }()
		synctest.Wait()
		if len(result) > 0 || !c.isPartitioned() {
			t.Fatal("upgrade did not wait for ring stability")
		}
		if code := <-result; code != 204 || time.Since(start) < 125*time.Millisecond || time.Since(start) > 150*time.Millisecond {
			t.Fatalf("upgrade after recovery returned %d after %s", code, time.Since(start))
		}
	})
}

func TestUpgradeWaitLimitAndCancellation(t *testing.T) {
	t.Setenv("ONCEWIRE_DRAIN", "1")
	t.Setenv("ONCEWIRE_PROBES", "0")
	synctest.Test(t, func(t *testing.T) {
		c, _ := testCluster(t)
		serving(c)
		start := time.Now()
		c.lease.adopted.Store(&start)
		l := &nodeLifecycle{}
		stop, err := l.start(c, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		defer stop()
		h := l.guard(http.NotFoundHandler())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		results := make(chan int, maxWaitingUpgrades+1)
		startWaiter := func(ctx context.Context) {
			go func() { results <- upgradeStatus(ctx, h) }()
		}
		startWaiter(ctx)
		for i := 1; i < maxWaitingUpgrades; i++ {
			startWaiter(t.Context())
		}
		synctest.Wait()
		if l.waitingUpgrades.Load() != maxWaitingUpgrades || upgradeStatus(t.Context(), h) != 503 || !time.Now().Equal(start) {
			t.Fatal("full queue must reject immediately")
		}
		cancel()
		synctest.Wait()
		if len(results) != 1 || <-results != 503 || l.waitingUpgrades.Load() != maxWaitingUpgrades-1 {
			t.Fatal("canceled handshake held a slot")
		}
		startWaiter(t.Context())
		synctest.Wait()
		if len(results) != 0 || l.waitingUpgrades.Load() != maxWaitingUpgrades {
			t.Fatal("released slot unavailable")
		}
		done := make(chan struct{})
		go func() {
			l.drainAccess(&http.Server{}, globals.sessionStore)
			close(done)
		}()
		defer func() { <-done }()
		synctest.Wait()
		if len(results) != maxWaitingUpgrades || l.waitingUpgrades.Load() != 0 ||
			upgradeStatus(t.Context(), h) != 503 || !time.Now().Equal(start) {
			t.Fatal("drain did not immediately reject pending and new upgrades")
		}
		for range maxWaitingUpgrades {
			if <-results != 503 {
				t.Fatal("pending upgrade got through")
			}
		}
	})
}

func TestUpgradeMinorityAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := testCluster(t)
		l := &nodeLifecycle{drain: true}
		h := l.guard(http.NotFoundHandler())
		start := time.Now()
		if upgradeStatus(t.Context(), h) != 503 || !time.Now().Equal(start) {
			t.Fatal("isolated node delayed gateway fallback")
		}
		// Pings keep arriving, but no majority agrees on the ring.
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			for {
				c.recordAck(c.nodes["b"], "", time.Now(), false)
				select {
				case <-stop:
					return
				case <-time.After(100 * time.Millisecond):
				}
			}
		}()
		synctest.Wait()
		if code := upgradeStatus(t.Context(), h); code != 503 || time.Since(start) != 2500*time.Millisecond ||
			!c.isPartitioned() || l.waitingUpgrades.Load() != 0 {
			t.Fatalf("unresolved ring returned %d after %s", code, time.Since(start))
		}
	})
}
