package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/tinode/chat/server/publishstats"
	"github.com/tinode/chat/server/store/types"
)

func TestPublishStages(t *testing.T) {
	if strings.Contains(scrape(t), "tinode_publish_stage_seconds") {
		t.Fatal("stages enabled by default")
	}
	reg := prometheus.NewRegistry()
	old := publishstats.Active.Swap(publishstats.New(reg))
	defer publishstats.Active.Store(old)
	read := func() string {
		w := httptest.NewRecorder()
		promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
	before := seriesOf(read())

	s := test_makeSession(1)
	q := make(chan *ClientComMessage, 1)
	s.subs = map[string]*Subscription{"grpCanary": {broadcast: q}}
	guard := newOverloadGuard(1, 0)
	guard.level.Store(1000)
	guard.random = func() float64 { return 0 }
	limited(t, nil, guard)
	for range 2 {
		s.dispatchRaw([]byte(`{"pub":{"id":"canary","topic":"grpCanary","content":"test"}}`))
	}
	if len(q) != 1 {
		t.Fatal("expected one queued publish")
	}
	msg := <-q
	topic := &Topic{name: "grpCanary", xoriginal: "grpCanary", cat: types.TopicCatGrp}
	topic.handleClientMsg(msg)
	msg.reply(ErrServiceUnavailableReply(msg, time.Now()))
	msg.reply(ErrPermissionDeniedReply(msg, time.Now()))
	(&ClientComMessage{sess: s, Get: &MsgClientGet{}}).reply(ErrServiceUnavailableReply(msg, time.Now()))
	topic.broadcastToSessions(&ServerComMessage{Data: &MsgServerData{}})
	topic.broadcastToSessions(&ServerComMessage{Pres: &MsgServerPres{}})

	got := read()
	for _, want := range []string{
		`tinode_publish_503_total{reason="queue_full"} 1`,
		`tinode_publish_503_total{reason="overload"} 1`,
		`tinode_publish_503_total{reason="other"} 1`,
		`tinode_publish_stage_seconds_count{stage="topic_queue"} 1`,
		`tinode_publish_stage_seconds_count{stage="service"} 1`,
		`tinode_publish_stage_seconds_count{stage="broadcast"} 1`,
	} {
		if !strings.Contains(got, want+"\n") {
			t.Error("missing", want)
		}
	}
	if strings.Contains(got, "Canary") || strings.Contains(got, "canary") || len(seriesOf(got)) != len(before) {
		t.Fatal("unexpected labels")
	}
}
