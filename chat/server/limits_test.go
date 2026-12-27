package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/store/types"
)

func TestPubLimiter(t *testing.T) {
	l := newPubLimiter(10, 30)
	now := time.Now()
	take := func(uid types.Uid, n int) (allowed int) {
		for range n {
			if l.take(uid, now) == 0 {
				allowed++
			}
		}
		return
	}
	if n := take(1, 100); n != 30 {
		t.Fatal("burst", n)
	}
	if n := take(2, 5); n != 5 {
		t.Fatal("another account is affected", n)
	}
	wait := l.take(1, now)
	if wait != 100*time.Millisecond {
		t.Fatal("wrong hint", wait)
	}
	now = now.Add(wait - 1)
	if take(1, 1) != 0 {
		t.Fatal("the hint is too long")
	}
	now = now.Add(1)
	if take(1, 5) != 1 {
		t.Fatal("the hint is too short")
	}
	now = now.Add(time.Second)
	if n := take(1, 100); n != 10 {
		t.Fatal("rate", n)
	}
	now = now.Add(time.Hour)
	if n := take(1, 100); n != 30 {
		t.Fatal("more than the burst was saved up", n)
	}
	// The clock must not go back, but if it does nobody is locked out for longer.
	if wait := l.take(1, now.Add(-time.Second)); wait > 1200*time.Millisecond {
		t.Fatal(wait)
	}
	if newPubLimiter(0, 30) != nil || newPubLimiter(10, 0) != nil || (*pubLimiter)(nil).take(1, now) != 0 {
		t.Fatal("zero must disable the limit")
	}
}

func TestPubLimiterMemory(t *testing.T) {
	l := newPubLimiter(10, 30)
	now := time.Now()
	size := func() (n int) {
		for i := range l.shards {
			n += len(l.shards[i].full)
		}
		return
	}
	for uid := range types.Uid(2 * pubLimitShards * pubLimitShardUsers) {
		if l.take(uid+1, now) != 0 {
			t.Fatal("a new account is refused because of the others")
		}
	}
	if size() > pubLimitShards*pubLimitShardUsers {
		t.Fatal("no limit", size())
	}
	// Those who have a bucket are still limited.
	for range 29 {
		l.take(1, now)
	}
	if l.take(1, now) == 0 {
		t.Fatal("limit lost")
	}
	l.sweep(now.Add(200 * time.Millisecond))
	if size() != 1 {
		t.Fatal("used buckets dropped, or unused ones kept", size())
	}
	l.sweep(now.Add(time.Minute))
	if size() != 0 {
		t.Fatal("not returned", size())
	}
}

func TestPubLimiterConcurrent(t *testing.T) {
	l := newPubLimiter(1, 50)
	now := time.Now()
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if l.take(7, now) == 0 {
					allowed.Add(1)
				}
				l.sweep(now)
			}
		})
	}
	wg.Wait()
	if allowed.Load() != 50 {
		t.Fatal(allowed.Load())
	}
}

func limited(t *testing.T, limiter *pubLimiter, guard *overloadGuard) {
	oldLimit, oldGuard, oldRedis := globals.pubLimit, globals.overload, globals.pubRedis
	t.Cleanup(func() {
		if globals.pubRedis != nil && globals.pubRedis != oldRedis {
			globals.pubRedis.close()
		}
		globals.pubLimit, globals.overload, globals.pubRedis = oldLimit, oldGuard, oldRedis
	})
	globals.pubRedis = nil
	globals.pubLimit, globals.overload = limiter, guard
}

func retryAfter(t *testing.T, ctrl *MsgServerCtrl, code int, what string) int {
	t.Helper()
	params, _ := ctrl.Params.(map[string]any)
	wait, _ := params["retry_after"].(int)
	if ctrl.Code != code || params["what"] != what || wait < 1 {
		t.Fatalf("unexpected reply %+v", ctrl)
	}
	return wait
}

// Sessions and topics of an account share the bucket. Other requests are free.
func TestPublishRate(t *testing.T) {
	limited(t, newPubLimiter(1, 2), nil)
	topic := make(chan *ClientComMessage, 100)
	session := func(uid types.Uid) *Session {
		s := test_makeSession(uid)
		s.subs = map[string]*Subscription{}
		for _, name := range []string{"grpOne", "grpTwo"} {
			s.addSub(name, &Subscription{broadcast: topic, meta: topic})
		}
		return s
	}
	phone, laptop, other := session(1), session(1), session(2)
	send := func(s *Session, topic string) {
		s.dispatchRaw([]byte(`{"pub":{"id":"7","topic":"` + topic + `","content":"hi"}}`))
	}
	send(phone, "grpOne")
	send(laptop, "grpTwo")
	send(phone, "grpTwo")
	if len(topic) != 2 || len(laptop.send) != 0 {
		t.Fatal("wrong messages passed", len(topic))
	}
	ctrl := (<-phone.send).(*ServerComMessage).Ctrl
	if wait := retryAfter(t, ctrl, 429, "rate"); wait > 1000 || ctrl.Id != "7" || ctrl.Text != "too many requests" {
		t.Fatal(ctrl)
	}
	send(other, "grpOne")
	phone.dispatchRaw([]byte(`{"note":{"topic":"grpOne","what":"read","seq":1}}`))
	phone.dispatchRaw([]byte(`{"get":{"id":"8","topic":"grpOne","what":"desc"}}`))
	if len(topic) != 5 || len(phone.send) != 0 {
		t.Fatal("limited too much", len(topic))
	}
}

func testGuard() (*overloadGuard, func(ticks int, each time.Duration, saves int)) {
	g := newOverloadGuard(10, 100*time.Millisecond)
	now := g.epoch
	return g, func(ticks int, each time.Duration, saves int) {
		for range ticks {
			for range saves {
				g.begin(now)
				g.end(now, now.Add(each))
			}
			now = now.Add(overloadTick)
			g.step(now)
		}
	}
}

func TestOverloadByLatency(t *testing.T) {
	g, run := testGuard()
	run(20, 10*time.Millisecond, 20)
	if g.level.Load() != 0 || g.admitPub() != 0 || g.admitBulk() != 0 {
		t.Fatal("refused without a reason")
	}
	// One slow tick is not an overload.
	run(1, 500*time.Millisecond, 20)
	if g.level.Load() != 0 {
		t.Fatal("no patience")
	}
	g, run = testGuard()

	g.random = func() float64 { return 0.5 }
	run(4, time.Second, 20)
	if g.admitBulk() == 0 || g.admitPub() != 0 {
		t.Fatal("bulk reads must be refused first", g.level.Load())
	}
	run(20, time.Second, 20)
	if g.level.Load() != 1000 {
		t.Fatal(g.level.Load())
	}
	if wait := g.admitPub(); wait < time.Second || wait > 6*time.Second {
		t.Fatal("not refused", wait)
	}
	g.random = func() float64 { return 0.95 }
	if g.admitPub() != 0 {
		t.Fatal("nothing would show that the database has recovered")
	}

	// Between a half of the limit and the limit it recovers too, but slowly.
	run(overloadWindow, 70*time.Millisecond, 20)
	level := g.level.Load()
	run(20, 70*time.Millisecond, 20)
	if now := g.level.Load(); level == 0 || now != level-20*overloadDrift {
		t.Fatal("not slow", level, now)
	}
	run(100, 70*time.Millisecond, 20)
	if g.level.Load() != 0 {
		t.Fatal("refuses work without an overload", g.level.Load())
	}
	run(20, time.Second, 20)
	level = g.level.Load()

	last, ticks := level, 0
	for ; g.level.Load() > 0; ticks++ {
		run(1, 10*time.Millisecond, 20)
		if now := g.level.Load(); now > last || last-now > overloadFall || ticks > 100 {
			t.Fatal("must recover step by step", last, now)
		} else {
			last = now
		}
	}
	if ticks < 10 {
		t.Fatal("recovered at once", ticks)
	}
}

func TestOverloadByCount(t *testing.T) {
	g := newOverloadGuard(10, 0)
	now := g.epoch
	for range 11 {
		g.begin(now)
	}
	g.step(now)
	g.step(now)
	if g.level.Load() == 0 {
		t.Fatal("too many messages are being written")
	}
	for range 11 {
		g.end(now, now)
	}
	for range 100 {
		g.step(now)
	}
	if g.level.Load() != 0 || g.inflight != 0 || g.started != 0 {
		t.Fatal("not recovered")
	}
	if newOverloadGuard(0, 0) != nil || (*overloadGuard)(nil).admitPub() != 0 || (*overloadGuard)(nil).admitBulk() != 0 {
		t.Fatal("zero must disable the protection")
	}
}

// If the database hangs, nothing finishes and there are no latencies to look at.
func TestOverloadByStuckSaves(t *testing.T) {
	g := newOverloadGuard(0, 100*time.Millisecond)
	for range overloadSamples {
		g.begin(g.epoch)
	}
	g.step(g.epoch.Add(500 * time.Millisecond))
	g.step(g.epoch.Add(time.Second))
	if g.level.Load() == 0 {
		t.Fatal("not noticed")
	}
}

func TestOverloadConcurrent(t *testing.T) {
	g := newOverloadGuard(10, time.Second)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 200 {
				now := time.Now()
				g.begin(now)
				g.admitPub()
				g.end(now, time.Now())
			}
		})
	}
	// There is only one ticker.
	wg.Go(func() {
		for range 200 {
			g.step(time.Now())
		}
	})
	wg.Wait()
	if g.inflight != 0 || g.started != 0 {
		t.Fatal("lost count", g.inflight, g.started)
	}
}

func TestBulkRead(t *testing.T) {
	for _, tc := range []struct {
		req  *MsgGetOpts
		bulk bool
	}{
		{nil, true}, {&MsgGetOpts{}, true}, {&MsgGetOpts{Limit: 1000}, true}, {&MsgGetOpts{SinceId: 5}, true},
		{&MsgGetOpts{SinceId: 1, BeforeId: 101, Limit: 100}, true},
		{&MsgGetOpts{Limit: 24}, false}, {&MsgGetOpts{SinceId: 41, BeforeId: 60, Limit: 100}, false},
		{&MsgGetOpts{SinceId: 41, BeforeId: 60}, false}, {&MsgGetOpts{BeforeId: 30}, false},
		{&MsgGetOpts{IdRanges: []MsgRange{{LowId: 1}, {LowId: 4, HiId: 9}}}, false},
		{&MsgGetOpts{IdRanges: []MsgRange{{LowId: 1, HiId: 500}}}, true},
	} {
		if isBulkRead(tc.req) != tc.bulk {
			t.Errorf("%+v", tc.req)
		}
	}
}

// Nothing is written, no number is taken, nobody else hears of it. Reports of what
// was read and small gaps are served.
func TestOverloadedTopic(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpBusy", true)
	defer h.tearDown()
	guard := newOverloadGuard(1, 0)
	guard.level.Store(1000)
	guard.random = func() float64 { return 0 }
	limited(t, nil, guard)
	h.topic.lastID, h.topic.announcedID = 9, 9
	h.mm.EXPECT().GetAll("grpBusy", h.uids[0], gomock.Any()).Return(nil, nil)
	h.ss.EXPECT().Update("grpBusy", h.uids[0], gomock.Any())
	s := h.sessions[0]
	msg := func() *ClientComMessage {
		return &ClientComMessage{Id: "1", Original: "grpBusy", RcptTo: "grpBusy", AsUser: h.uids[0].UserId(), sess: s, Timestamp: types.TimeNow()}
	}
	pub := msg()
	pub.Pub = &MsgClientPub{Content: "hi"}
	h.topic.handleClientMsg(pub)
	h.topic.replyGetData(s, h.uids[0], false, nil, msg())
	h.topic.replyGetData(s, h.uids[0], false, &MsgGetOpts{SinceId: 5, BeforeId: 10}, msg())
	note := msg()
	note.Note = &MsgClientNote{Topic: "grpBusy", What: "read", SeqId: 9}
	h.topic.handleNote(note, false)
	h.finish()

	var codes []int
	for _, m := range h.results[0].messages {
		if ctrl := m.(*ServerComMessage).Ctrl; ctrl != nil {
			codes = append(codes, ctrl.Code)
			if ctrl.Code == 503 {
				retryAfter(t, ctrl, 503, "overload")
			}
		}
	}
	if !slices.Equal(codes, []int{503, 503, 204}) {
		t.Fatal(codes)
	}
	if h.topic.lastID != 9 || h.topic.perUser[h.uids[0]].readID != 9 || guard.inflight != 0 {
		t.Fatal("state changed, or the report was refused")
	}
	for _, m := range h.results[1].messages {
		if m.(*ServerComMessage).Data != nil {
			t.Fatal("refused message was broadcast")
		}
	}
}

// Accepted before the overload: it must be saved and confirmed.
func TestOverloadDoesNotInterrupt(t *testing.T) {
	guard := newOverloadGuard(1, 0)
	limited(t, nil, guard)
	result, err := saveMessage(func() (types.MessageSaveResult, error) {
		guard.level.Store(1000)
		return types.MessageSaveResult{Seq: 5}, nil
	})
	if err != nil || result.Seq != 5 || guard.inflight != 0 {
		t.Fatal(result, err)
	}
}

func scrape(t *testing.T) string {
	t.Helper()
	w := httptest.NewRecorder()
	metricsHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, _ := io.ReadAll(w.Result().Body)
	if w.Code != http.StatusOK {
		t.Fatal(w.Code)
	}
	return string(body)
}

func TestMetrics(t *testing.T) {
	ss := testSessions(t)
	ss.sessCache["one"] = &Session{proto: WEBSOCK, send: make(chan any, 5)}
	ss.sessCache["two"] = &Session{proto: GRPC, send: make(chan any, 5)}
	ss.sessCache["mux"] = &Session{proto: MULTIPLEX, send: make(chan any, 5)}
	for range 3 {
		ss.sessCache["one"].send <- 0
		ss.sessCache["mux"].send <- 0
		ss.sessCache["mux"].send <- 0
		if len(ss.sessCache["mux"].send) > 3 {
			break
		}
	}
	// Whatever is in the messages, the set of series does not grow.
	before := seriesOf(scrape(t))
	secret := "canary"
	for i := range 20 {
		s := &Session{proto: GRPC, sid: fmt.Sprint(secret, i), uid: types.Uid(i + 1), hangup: make(chan struct{}), send: make(chan any, 1)}
		s.disconnectSlow(slowQueueFull)
		s.countEnded()
		msg := &ClientComMessage{Id: secret, Original: "grp" + secret, sess: s, Origin: newPubOrigin()}
		s.written(&ServerComMessage{Ctrl: NoErrAccepted(secret, msg.Original, time.Now()).Ctrl, Origin: msg.Origin})
		saveMessage(func() (types.MessageSaveResult, error) {
			return types.MessageSaveResult{}, fmt.Errorf("%s %d", secret, i)
		})
	}
	text := scrape(t)
	if after := seriesOf(text); !slices.Equal(before, after) {
		t.Fatal("series depend on the traffic", len(before), len(after))
	}
	if strings.Contains(text, secret) {
		t.Fatal("IDs in the metrics")
	}
	for _, want := range []string{
		"tinode_live_sessions 2\n", "tinode_send_queue_depth_max 2\n",
		`tinode_messages_saved_total{result="success"}`, `tinode_messages_saved_total{result="failure"}`,
		`tinode_slow_client_disconnects_total{reason="queue_full"}`, `tinode_sessions_closed_total{reason="slow"}`,
		`tinode_throttled_total{kind="rate"}`, `tinode_throttled_total{kind="overload"}`, `tinode_throttled_total{kind="history"}`,
		"tinode_publish_ack_seconds_bucket", "tinode_message_save_seconds_bucket", "tinode_history_fetch_seconds_bucket",
		"tinode_publish_duplicates_total", "tinode_broadcast_deliveries_total", "tinode_cluster_forwards_total",
		"tinode_goroutines ", "tinode_heap_bytes ",
	} {
		if !strings.Contains(text, want) {
			t.Error("missing", want)
		}
	}
	for _, path := range []string{"/", "/debug/vars", "/debug/pprof/"} {
		w := httptest.NewRecorder()
		metricsHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusNotFound {
			t.Error(path, w.Code)
		}
	}
}

func seriesOf(text string) (series []string) {
	for line := range strings.Lines(text) {
		if !strings.HasPrefix(line, "#") {
			series = append(series, line[:strings.LastIndex(line, " ")])
		}
	}
	return
}

func traced(t *testing.T, share float64) {
	old := traceShare
	t.Cleanup(func() { traceShare = old })
	traceShare = share
}

func TestTraceOfPublish(t *testing.T) {
	traced(t, 1)
	limited(t, nil, nil)
	const secret, cmid = "canary-content", "canary-cmid-12345678"
	output := captureMessageLogs(t)
	var h TopicTestHelper
	h.setUp(t, 3, types.TopicCatGrp, "grpCanary", true)
	defer h.tearDown()
	save := func(result types.MessageSaveResult) {
		h.mm.EXPECT().SaveNumbered(gomock.Any(), gomock.Any(), true, gomock.Any()).DoAndReturn(
			func(m *types.Message, _ []string, _ bool, _ types.MessageDedupKey) (types.MessageSaveResult, error) {
				if !result.Duplicate {
					m.SeqId = 1
				}
				return result, nil
			})
	}
	s := h.sessions[0]
	s.ver = 22
	toTopic := make(chan *ClientComMessage, 1)
	s.addSub("grpCanary", &Subscription{broadcast: toTopic})
	publish := func() {
		s.dispatchRaw([]byte(`{"pub":{"id":"canary-id","topic":"grpCanary","head":{"x-im-cmid":"` + cmid + `","name":"canary.pdf"},"content":"` + secret + `"}}`))
		h.topic.handleClientMsg(<-toTopic)
	}
	save(types.MessageSaveResult{})
	publish()
	save(types.MessageSaveResult{Duplicate: true, Seq: 1})
	publish()
	h.finish()
	// The write loop of the connection.
	for _, m := range h.results[0].messages {
		s.written(m.(*ServerComMessage))
	}

	format := regexp.MustCompile(`trace id=([0-9a-f]{16}) ms=\d{6}\.\d{3} node=single event=(\w+)(.*)`)
	events := map[string][]string{}
	var ids []string
	for line := range strings.Lines(output.String()) {
		if !strings.Contains(line, "trace id=") {
			continue
		}
		m := format.FindStringSubmatch(line)
		if m == nil {
			t.Fatal("bad format", line)
		}
		if events[m[1]] == nil {
			ids = append(ids, m[1])
		}
		events[m[1]] = append(events[m[1]], m[2]+m[3])
		for _, private := range []string{"canary", "Canary", h.uids[0].UserId(), h.uids[0].String(), s.sid} {
			if strings.Contains(line, private) {
				t.Fatal("private data in", line)
			}
		}
	}
	if len(ids) != 2 {
		t.Fatal("one ID per request expected", ids)
	}
	if got := strings.Join(events[ids[0]], ","); got != "received,saved,broadcast copies=3,acked code=202" {
		t.Fatal(got)
	}
	if got := strings.Join(events[ids[1]], ","); got != "received,duplicate,acked code=202" {
		t.Fatal(got)
	}
}

func TestTraceShare(t *testing.T) {
	traced(t, 0)
	output := captureMessageLogs(t)
	o := newPubOrigin()
	o.trace("received")
	(*PubOrigin)(nil).trace("received")
	if o.Trace != "" || output.Len() != 0 {
		t.Fatal("traced by default")
	}
	traceShare = 0.5
	n := 0
	for range 1000 {
		if newPubOrigin().Trace != "" {
			n++
		}
	}
	if n < 350 || n > 650 {
		t.Fatal(n)
	}
}

type tracePeer struct{ got chan *ClusterReq }

func (p *tracePeer) TopicMaster(req *ClusterReq, _ *bool) error { p.got <- req; return nil }

// The ID goes to the master with the request, and comes back with the reply.
func TestTraceCrossesCluster(t *testing.T) {
	traced(t, 1)
	output := captureMessageLogs(t)
	peer := &tracePeer{got: make(chan *ClusterReq, 1)}
	n := peerNode(t, peer)
	n.name, n.done = "b", make(chan bool)
	origin := newPubOrigin()
	n.p2mSender.push(&ClusterReq{ReqType: ProxyReqBroadcast, CliMsg: &ClientComMessage{Id: "1", Pub: &MsgClientPub{}, Origin: origin}})
	close(n.done)
	n.p2mSenderLoop()
	remote := (<-peer.got).CliMsg
	if remote.Origin == nil || remote.Origin.Trace != origin.Trace || !remote.Origin.At.Equal(origin.At) {
		t.Fatal("lost on the way to the master")
	}
	if !strings.Contains(output.String(), origin.Trace) || !strings.Contains(output.String(), "event=forwarded to=b") {
		t.Fatal(output.String())
	}

	answers := &busyPeer{}
	back, mux := muxTo(t, answers, 4)
	remote.sess = &Session{proto: PROXY, sid: "client", multi: mux, proxyReq: ProxyReqBroadcast}
	remote.reply(NoErrAccepted("1", "grpOne", time.Now()))
	go back.sendReplies()
	eventually(t, "no reply", func() bool { return len(answers.received()) == 1 })
	if o := answers.received()[0].SrvMsg.Origin; o == nil || o.Trace != origin.Trace {
		t.Fatal("lost on the way back")
	}
}
