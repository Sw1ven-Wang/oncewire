package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tinode/chat/server/logs"
)

// The isolated lab follows a single conversation. Do not record identities,
// credentials or message content, even with the diagnostic switch enabled.
var recoveryTrace = os.Getenv("ONCEWIRE_RECOVERY_TRACE") == "1"

func traceOwnership(ctx context.Context, c *Cluster) {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	var writable bool
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			next := !c.isPartitioned() && c.leaseHeld()
			if next != writable {
				logs.Info.Println("recovery: writable", next)
				writable = next
			}
		}
	}
}

// Probes and connection draining can be enabled independently. The main
// listener starts after the internal metrics listener and the RPC server.
type nodeLifecycle struct {
	master                     drainQueue
	probes, drain              bool
	started, draining, removed atomic.Bool
	lastGood                   atomic.Pointer[time.Time]
	waitingUpgrades            atomic.Int32
	stopUpgrades               chan struct{}
}

type databasePinger interface{ PingContext(context.Context) error }

func (l *nodeLifecycle) start(c *Cluster, adapter any, metricsAddr string) (func(), error) {
	l.probes = os.Getenv("ONCEWIRE_PROBES") == "1"
	l.drain = os.Getenv("ONCEWIRE_DRAIN") == "1"
	if l.drain {
		l.stopUpgrades = make(chan struct{})
	}
	if !l.probes {
		return func() {}, nil
	}
	db, ok := adapter.(databasePinger)
	if !ok || metricsAddr == "" || c == nil || c.fo == nil {
		return nil, errors.New("internal probes require a metrics listener, MySQL and cluster failover")
	}
	ctx, cancel := context.WithCancel(context.Background())
	if recoveryTrace {
		go traceOwnership(ctx, c)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if !l.started.Load() || l.draining.Load() {
					continue
				}
				probe, stop := context.WithTimeout(ctx, 450*time.Millisecond)
				err := db.PingContext(probe)
				stop()
				l.sample(c, err == nil, time.Now())
			}
		}
	}()
	return func() { cancel(); <-done }, nil
}

func (l *nodeLifecycle) sample(c *Cluster, dbOK bool, now time.Time) {
	if dbOK && !c.isPartitioned() && c.leaseHeld() {
		l.lastGood.Store(&now)
	}
}

// Tolerate a short election or database stall. A blocked sampler cannot keep
// the node ready indefinitely. All writes still check the lease immediately.
func (l *nodeLifecycle) canServe(now time.Time) bool {
	good := l.lastGood.Load()
	return l.started.Load() && !l.draining.Load() && good != nil && now.Sub(*good) < 4*time.Second
}

func (l *nodeLifecycle) register(mux *http.ServeMux) {
	if l == nil || !l.probes {
		return
	}
	for path, check := range map[string]func() bool{
		"GET /startup": l.started.Load,
		"GET /live":    func() bool { return true },
		"GET /ready":   func() bool { return l.canServe(time.Now()) },
	} {
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			if !check() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
	}
}

const maxWaitingUpgrades = 128

// During a ring change all reachable peers may reject even "hi". Wait before
// upgrading, without creating a session or changing any ownership checks.
func (l *nodeLifecycle) allowUpgrade(ctx context.Context, c *Cluster) bool {
	if l.draining.Load() || ctx.Err() != nil {
		return false
	}
	if !c.isPartitioned() {
		return true
	}
	// Fresh pings, irrespective of ring, tell us whether waiting could
	// help. A node without a live majority should let the gateway retry.
	if c.stopped.Load() || !c.hasQuorum("") {
		return false
	}
	waiting := l.waitingUpgrades.Add(1)
	defer l.waitingUpgrades.Add(-1)
	if waiting > maxWaitingUpgrades {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-l.stopUpgrades:
			return false
		case <-tick.C:
			if ctx.Err() != nil || l.draining.Load() || c.stopped.Load() || !c.hasQuorum("") {
				return false
			}
			if !c.isPartitioned() {
				return true
			}
		}
	}
}

func (l *nodeLifecycle) guard(next http.Handler) http.Handler {
	if l == nil || !l.drain {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if l.removed.Load() || websocket.IsWebSocketUpgrade(r) && !l.allowUpgrade(r.Context(), globals.cluster) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}
