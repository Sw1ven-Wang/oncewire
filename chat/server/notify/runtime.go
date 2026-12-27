// Package notify delivers committed private messages without waiting for
// Kafka or a notification provider on the chat connection.
package notify

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/tinode/chat/server/logs"
	t "github.com/tinode/chat/server/store/types"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	topic              = "oncewire-notifications-v1"
	group              = "oncewire-devices-v1"
	defaultConcurrency = 64
	maxConcurrency     = 64
)

func sendConcurrency(raw string) (int, error) {
	if raw == "" {
		return defaultConcurrency, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxConcurrency {
		return 0, errors.New("notification concurrency must be between 1 and 64")
	}
	return n, nil
}

type Storage interface {
	ConfigureNotifications(func() bool, time.Duration)
	NotificationPool() (*sqlx.DB, error)
	NotificationCheck(context.Context, *sqlx.DB, int64, string, string) (string, bool, t.Message, t.DeviceDef, error)
	UserUnreadCount(...t.Uid) (map[t.Uid]int, error)
}
type service struct {
	db            *sqlx.DB
	store         Storage
	brokers       []string
	events, tasks budget
	taskSpace     atomic.Int64
	gauges        *prometheus.GaugeVec
	counters      *prometheus.CounterVec
	claimTime     prometheus.Histogram
	worker        bool
	concurrency   int
	node          string
	send          Sender
	hooks         Hooks
}
type Hooks struct {
	AfterPublish, AfterPlan, AfterClaim func()
}

func newID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
func (s *service) client(opts ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(s.brokers...), kgo.DialTimeout(2 * time.Second), kgo.RequestTimeoutOverhead(2 * time.Second)}, opts...)...)
}
func (s *service) count(what string, n int) {
	s.counters.WithLabelValues(what).Add(float64(n))
}
func (s *service) set(what string, n int64) {
	s.gauges.WithLabelValues(what).Set(float64(n))
}

// Start registers only the mode in the default configuration. Consumers
// run the same binary with a separate process, pool and metrics endpoint.
func Start(parent context.Context, reg *prometheus.Registry, adp any, node string, sender Sender, hooks Hooks) (func(), error) {
	enabled := prometheus.NewGauge(prometheus.GaugeOpts{Name: "tinode_notify_enabled", Help: "Transactional private notifications enabled."})
	reg.MustRegister(enabled)
	mode := os.Getenv("ONCEWIRE_NOTIFY_MODE")
	if (mode == "" || mode == "off") && sender == nil {
		return func() {}, nil
	}
	db, ok := adp.(Storage)
	brokers := os.Getenv("ONCEWIRE_NOTIFY_BROKERS")
	if !ok || mode != "kafka" || brokers == "" || strings.ContainsAny(brokers, "@/ \n\t") {
		return nil, errors.New("invalid notification mode, adapter or endpoints")
	}
	ttl := 6 * time.Hour
	if v := os.Getenv("ONCEWIRE_NOTIFY_TTL"); v != "" {
		var err error
		ttl, err = time.ParseDuration(v)
		if err != nil || ttl < time.Second || ttl >= 24*time.Hour || ttl%time.Second != 0 {
			return nil, errors.New("invalid notification lifetime")
		}
	}
	var concurrency int
	if sender != nil {
		var err error
		concurrency, err = sendConcurrency(os.Getenv("ONCEWIRE_NOTIFY_CONCURRENCY"))
		if err != nil {
			return nil, err
		}
	}
	pool, err := db.NotificationPool()
	if err != nil {
		return nil, errors.New("notification pool unavailable")
	}
	pool.SetMaxOpenConns(8)
	pool.SetMaxIdleConns(8)
	s := &service{db: pool, store: db, brokers: strings.Split(brokers, ","), worker: sender != nil, concurrency: concurrency, node: node, send: sender, hooks: hooks}
	s.gauges = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "tinode_notify", Help: "Shared notification queue gauges. Use max across replicas."}, []string{"kind"})
	s.counters = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tinode_notify_total", Help: "Local notification outcomes."}, []string{"result"})
	s.claimTime = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tinode_notify_claim_seconds", Help: "Relay head query time.", Buckets: prometheus.ExponentialBuckets(0.0001, 2, 14)})
	reg.MustRegister(s.gauges, s.counters, s.claimTime)
	for _, v := range []string{"dropped", "task_capacity", "retry", "provider_auth", "failed", "accepted", "expired", "bad_record", "missing", "replayed", "published", "kafka_error", "db_error"} {
		s.count(v, 0)
	}
	enabled.Set(1)
	s.set("ttl_seconds", int64(ttl/time.Second))
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	launch := func(f func(context.Context)) { wg.Go(func() { f(ctx) }) }
	s.refreshBudget(ctx, true)
	launch(func(ctx context.Context) {
		for sleep(ctx, time.Second) {
			s.refresh(ctx)
		}
	})
	if s.worker {
		s.set("send_concurrency", int64(concurrency))
		launch(s.consume)
		launch(s.dispatch)
	} else {
		db.ConfigureNotifications(func() bool {
			if s.events.take(1) {
				return true
			}
			s.count("dropped", 1)
			return false
		}, ttl)
		for shard := range t.NotificationShards {
			launch(func(ctx context.Context) { s.relay(ctx, shard) })
		}
		launch(s.monitorKafka)
		launch(s.cleanup)
	}
	return func() { cancel(); wg.Wait(); pool.Close() }, nil
}

func (s *service) bad(reason string) {
	s.count(reason, 1)
	// The input and broker errors may contain credentials.
	logs.Warn.Println("notification record skipped:", reason)
}
