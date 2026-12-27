// Package publishstats records optional publish timings on the topic and in MySQL.
package publishstats

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

// Active stays nil unless publish_metrics is enabled at startup.
var Active atomic.Pointer[Metrics]

// Cause identifies the branch which returned a 503 for a publish.
type Cause int

const (
	Other Cause = iota
	QueueFull
	Overload
	RateUnavailable
	causeCount
)

type Metrics struct {
	Unavailable                      [causeCount]prometheus.Counter
	Queue, Service, Broadcast        prometheus.Observer
	Conn, Begin, Lock, Write, Commit prometheus.Observer
}

// New binds all labels once, even for stages with no observations yet.
func New(reg prometheus.Registerer) *Metrics {
	rejected := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tinode_publish_503_total", Help: "Publish replies with status 503 by rejection branch.",
	}, []string{"reason"})
	stages := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "tinode_publish_stage_seconds", Help: "Wall time per publish stage. db_lock includes the SELECT FOR UPDATE round trip.",
		Buckets: []float64{.000001, .000005, .00001, .000025, .00005, .0001, .00025, .0005, .001, .002, .003, .004, .005, .006, .008, .01, .015, .025, .05, .1, .2, .5, 1, 1.25, 1.5, 1.75, 2, 2.5, 3, 5, 10, 30},
	}, []string{"stage"})
	reg.MustRegister(rejected, stages)
	stage := stages.WithLabelValues
	return &Metrics{
		Unavailable: [causeCount]prometheus.Counter{
			Other:           rejected.WithLabelValues("other"),
			QueueFull:       rejected.WithLabelValues("queue_full"),
			Overload:        rejected.WithLabelValues("overload"),
			RateUnavailable: rejected.WithLabelValues("rate_unavailable"),
		},
		Queue: stage("topic_queue"), Service: stage("service"), Broadcast: stage("broadcast"),
		Conn: stage("db_conn"), Begin: stage("db_begin"), Lock: stage("db_lock"),
		Write: stage("db_write"), Commit: stage("db_commit"),
	}
}
