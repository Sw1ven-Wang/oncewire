//go:build mysql

package mysql

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/tinode/chat/server/publishstats"
)

func TestPublishStages(t *testing.T) {
	a := messageDB(t)
	a.db.SetMaxOpenConns(1)
	registry := prometheus.NewRegistry()
	old := publishstats.Active.Swap(publishstats.New(registry))
	defer publishstats.Active.Store(old)
	const id = "test-metrics-1234"
	for i, want := range []bool{false, true} {
		saved, err := saveTestMessage(a, id, "text")
		if err != nil || saved.Duplicate != want || saved.Seq != 1 {
			t.Fatal(i, saved, err)
		}
		if a.db.Stats().InUse != 0 {
			t.Fatal("connection not returned")
		}
	}
	groups, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]uint64{"db_conn": 2, "db_begin": 2, "db_lock": 2, "db_write": 1, "db_commit": 1}
	for _, family := range groups {
		if family.GetName() != "tinode_publish_stage_seconds" {
			continue
		}
		for _, m := range family.Metric {
			name := m.Label[0].GetValue()
			if n, ok := want[name]; ok && m.Histogram.GetSampleCount() == n && m.Histogram.GetSampleSum() > 0 {
				delete(want, name)
			}
		}
	}
	if len(want) > 0 {
		t.Fatal("wrong observations", want)
	}
}
