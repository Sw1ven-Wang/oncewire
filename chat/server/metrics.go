package main

import (
	"net/http"
	"runtime"
	runtimemetrics "runtime/metrics"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/tinode/chat/server/logs"
)

// endReason tells why a client session has ended.
type endReason int32

const (
	// The client closed the connection, or it broke.
	endClient endReason = iota
	// Nothing was heard from the client.
	endTimeout
	// The client did not read fast enough, see disconnectSlow.
	endSlow
	// Long polling only: the client stopped polling.
	endExpired
	// The user was deleted or changed the password.
	endEvicted
	endShutdown
)

var endReasons = []string{endClient: "client", endTimeout: "timeout", endSlow: "slow", endExpired: "expired",
	endEvicted: "evicted", endShutdown: "shutdown"}

type rateFailure int

const rateOK rateFailure = -1

const (
	ratePoolWait rateFailure = iota
	rateTimedOut
	rateBackend
	rateCircuit
)

var rateReasons = []string{ratePoolWait: "pool_wait", rateTimedOut: "timeout", rateBackend: "backend", rateCircuit: "circuit"}

// throttledKind tells what was refused.
type throttledKind int

const (
	throttledRate throttledKind = iota
	throttledOverload
	throttledHistory
)

var throttledKinds = []string{throttledRate: "rate", throttledOverload: "overload", throttledHistory: "history"}

// saveResult is the outcome of writing one message.
type saveResult int

const (
	saveOK saveResult = iota
	saveFailed
	// The message itself is not acceptable: the topic or the attachment does not
	// exist, the ID was used for a different message.
	saveRejected
)

var saveResults = []string{saveOK: "success", saveFailed: "failure", saveRejected: "rejected"}

// serverMetrics are updated with atomic operations only: counters with labels are
// looked up once at the start. Labels must have a fixed set of values, never IDs.
type serverMetrics struct {
	registry     *prometheus.Registry
	incompatible *prometheus.CounterVec
	peerSchema   *prometheus.GaugeVec

	saved                     []prometheus.Counter
	slow                      []prometheus.Counter
	closed                    []prometheus.Counter
	throttled                 []prometheus.Counter
	duplicates                prometheus.Counter
	deliveries                prometheus.Counter
	forwards                  prometheus.Counter
	rateAdmitted, pubEnqueued prometheus.Counter
	rateFailures              []prometheus.Counter
	rateRedisSeconds          prometheus.Histogram
	rate, burst, rateRedis    prometheus.Gauge

	ackSeconds     prometheus.Histogram
	saveSeconds    prometheus.Histogram
	saveBatchSize  prometheus.Histogram
	historySeconds prometheus.Histogram
}

var metrics = newMetrics()

func newMetrics() *serverMetrics {
	m := &serverMetrics{registry: prometheus.NewRegistry()}
	labeled := func(name, help, label string, values []string) []prometheus.Counter {
		vec := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "tinode", Name: name, Help: help}, []string{label})
		m.registry.MustRegister(vec)
		counters := make([]prometheus.Counter, len(values))
		for i, value := range values {
			counters[i] = vec.WithLabelValues(value)
		}
		return counters
	}
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Namespace: "tinode", Name: name, Help: help})
		m.registry.MustRegister(c)
		return c
	}
	histogram := func(name, help string) prometheus.Histogram {
		h := prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: "tinode", Name: name, Help: help,
			Buckets: []float64{.001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10, 30}})
		m.registry.MustRegister(h)
		return h
	}

	m.incompatible = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tinode_cluster_handshake_rejections_total", Help: "Rejected cluster handshakes by reason."}, []string{"reason"})
	m.peerSchema = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "tinode_cluster_peer_schema", Help: "Schema observed at peer startup. Zero if unavailable."}, []string{"peer"})
	m.registry.MustRegister(m.incompatible, m.peerSchema)
	m.saved = labeled("messages_saved_total", "Attempts to write a message to the database.", "result", saveResults)
	m.slow = labeled("slow_client_disconnects_total", "Clients disconnected because they did not read fast enough.", "reason", slowReasons)
	m.closed = labeled("sessions_closed_total", "Client sessions which have ended.", "reason", endReasons)
	m.throttled = labeled("throttled_total", "Requests refused to limit the load.", "kind", throttledKinds)
	m.duplicates = counter("publish_duplicates_total", "Repeated messages which had already been saved.")
	m.deliveries = counter("broadcast_deliveries_total", "Copies of messages queued for clients of this node.")
	m.forwards = counter("cluster_forwards_total", "Client requests forwarded to the node which hosts the topic.")
	m.rateAdmitted = counter("rate_admitted_total", "Publishes admitted before entering the topic or forwarding queue.")
	m.pubEnqueued = counter("publish_enqueued_total", "Publishes put on the first queue at the connected node.")
	m.rateFailures = labeled("rate_unavailable_total", "Publishes refused because account quota could not be checked.", "reason", rateReasons)
	m.rateRedisSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "tinode_rate_redis_seconds", Help: "Redis quota check including dial and authentication, excluding pool wait.",
		Buckets: []float64{.00005, .0001, .00015, .0002, .00025, .0003, .0004, .0005, .00075, .001, .0015, .002, .003, .004, .005, .0075, .01, .015, .02, .03, .04, .05, .075, .1},
	})
	m.rate = prometheus.NewGauge(prometheus.GaugeOpts{Name: "tinode_rate_per_second", Help: "Configured account publish rate."})
	m.burst = prometheus.NewGauge(prometheus.GaugeOpts{Name: "tinode_rate_burst", Help: "Configured account publish burst."})
	m.rateRedis = prometheus.NewGauge(prometheus.GaugeOpts{Name: "tinode_rate_redis", Help: "Redis mode configured (1) or local mode (0)."})
	m.registry.MustRegister(m.rateRedisSeconds, m.rate, m.burst, m.rateRedis)
	m.ackSeconds = histogram("publish_ack_seconds", "Time from receiving a message to writing its confirmation to the client.")
	m.saveSeconds = histogram("message_save_seconds", "Time per database save, including retries.")
	m.saveBatchSize = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "tinode", Name: "message_batch_size", Help: "Messages submitted per database save, including singletons.",
		Buckets: prometheus.LinearBuckets(1, 1, 16),
	})
	m.registry.MustRegister(m.saveBatchSize)
	m.historySeconds = histogram("history_fetch_seconds", "Time to read one page of message history.")

	m.registry.MustRegister(&sessionCollector{
		live:  prometheus.NewDesc("tinode_live_sessions", "Connected clients.", nil, nil),
		depth: prometheus.NewDesc("tinode_send_queue_depth_max", "The longest queue of messages waiting for one client.", nil, nil),
	}, prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "tinode", Name: "goroutines", Help: "Running goroutines."},
		func() float64 { return float64(runtime.NumGoroutine()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "tinode", Name: "heap_bytes", Help: "Memory taken by heap objects."},
			func() float64 {
				// Unlike runtime.ReadMemStats, this does not stop the program.
				sample := []runtimemetrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
				runtimemetrics.Read(sample)
				return float64(sample[0].Value.Uint64())
			}))
	return m
}

// sessionCollector looks at the sessions only when the metrics are requested.
type sessionCollector struct {
	live, depth *prometheus.Desc
}

func (c *sessionCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.live
	ch <- c.depth
}

func (c *sessionCollector) Collect(ch chan<- prometheus.Metric) {
	live, depth := 0, 0
	if ss := globals.sessionStore; ss != nil {
		ss.Range(func(_ string, s *Session) bool {
			// The others represent nodes of the cluster.
			if !s.isMultiplex() {
				live++
				depth = max(depth, len(s.send))
			}
			return true
		})
	}
	ch <- prometheus.MustNewConstMetric(c.live, prometheus.GaugeValue, float64(live))
	ch <- prometheus.MustNewConstMetric(c.depth, prometheus.GaugeValue, float64(depth))
}

// markEnded records the reason. The first one counts: the others follow from it.
func (s *Session) markEnded(reason endReason) {
	s.ended.CompareAndSwap(0, int32(reason))
}

// countEnded is called once for every client session.
func (s *Session) countEnded() {
	metrics.closed[s.ended.Load()].Inc()
}

func metricsHandler() http.Handler {
	mux := http.NewServeMux()
	globals.lifecycle.register(mux)
	if c := globals.cluster; c != nil && globals.lifecycle != nil && globals.lifecycle.probes {
		mux.HandleFunc("GET /cluster", c.protocolStatus)
	}
	mux.Handle("GET /metrics", promhttp.HandlerFor(metrics.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 3}))
	return mux
}

// serveMetrics uses its own address: the metrics must not be public.
func serveMetrics(addr string) error {
	if addr == "" {
		return nil
	}
	lis, err := netListener(addr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: metricsHandler(), ReadHeaderTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second}
	go func() {
		logs.Err.Println("metrics: server failed", server.Serve(lis))
	}()
	logs.Info.Printf("metrics: served at [%s]/metrics", addr)
	return nil
}
