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
}

type databasePinger interface{ PingContext(context.Context) error }

func (l *nodeLifecycle) start(c *Cluster, adapter any, metricsAddr string) (func(), error) {
	l.probes = os.Getenv("ONCEWIRE_PROBES") == "1"
	l.drain = os.Getenv("ONCEWIRE_DRAIN") == "1"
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

func (l *nodeLifecycle) guard(next http.Handler) http.Handler {
	if l == nil || !l.drain {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A partitioned server rejects even "hi". Fail the upgrade instead:
		// the gateway can retry it and legacy clients keep their backoff.
		if l.removed.Load() || websocket.IsWebSocketUpgrade(r) &&
			(l.draining.Load() || globals.cluster.isPartitioned()) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}
