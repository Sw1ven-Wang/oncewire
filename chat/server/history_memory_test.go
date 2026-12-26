package main

import (
	"container/list"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/store/types"
)

func testLedger(t *testing.T) *historyLedger {
	old := historyMemory
	t.Cleanup(func() { historyMemory = old })
	historyMemory = &historyLedger{clients: map[historyKey]*historyClient{}}
	return historyMemory
}

func TestHistoryLimits(t *testing.T) {
	l := testLedger(t)
	const page = 100 * (128 << 10)
	client := &Session{proto: WEBSOCK, sid: "one"}
	first, second, third := l.open(client), l.open(client), l.open(client)
	if l.add(first, page) != nil || l.add(second, page) != nil {
		t.Fatal("two full pages of the largest messages must fit")
	}
	if err := l.add(third, page); err != errHistoryBusy {
		t.Fatal("client limit not applied", err)
	}
	l.drop(first)
	if err := l.add(third, page); err != nil {
		t.Fatal("memory not returned", err)
	}

	alone := l.open(&Session{proto: WEBSOCK})
	if err := l.add(alone, historyClientBytes+1); err != nil {
		t.Fatal("the only reply of a client", err)
	}
	if err := l.add(alone, historyReplyBytes); err != errHistoryTooLarge {
		t.Fatal("reply without a limit", err)
	}
	l.drop(alone)

	// Large replies leave some room for everybody else.
	for i := 0; ; i++ {
		if l.add(l.open(&Session{proto: WEBSOCK, sid: fmt.Sprint(i)}), page) != nil {
			break
		}
	}
	if l.total > historyNodeBytes {
		t.Fatal("node limit exceeded", l.total)
	}
	if err := l.add(l.open(&Session{proto: WEBSOCK}), 50000); err != nil {
		t.Fatal("small reply refused", err)
	}

	l.close(client)
	if l.add(second, 1) == nil {
		t.Fatal("reply of a closed session grows")
	}
	before := l.total
	l.drop(second)
	l.drop(third)
	if l.total != before {
		t.Fatal("returned twice")
	}
	client.terminating = 1
	if l.add(l.open(client), 1) == nil {
		t.Fatal("memory taken for a terminated session")
	}
}

func TestSlowClientIsDisconnected(t *testing.T) {
	l := testLedger(t)
	slow := &Session{proto: GRPC, sid: "slow", hangup: make(chan struct{})}
	fast := &Session{proto: GRPC, sid: "fast", hangup: make(chan struct{})}
	old := l.open(slow)
	l.add(old, historyClientBytes)
	if l.add(l.open(slow), 1) != errHistoryBusy || slow.disconnecting.Load() {
		t.Fatal("a client which is just over the limit must be asked to wait")
	}
	l.clients[old.key].since = time.Now().Add(-2 * historyStall)
	l.add(l.open(slow), 1)
	select {
	case <-slow.hangup:
	default:
		t.Fatal("slow client keeps the memory")
	}

	// Others are out of memory because of a slow client.
	slow.disconnecting.Store(false)
	slow.hangup = make(chan struct{})
	l.add(l.open(fast), historyNodeBytes-historyClientBytes)
	other := &Session{proto: GRPC, sid: "other", hangup: make(chan struct{})}
	if l.add(l.open(other), 2*historySmallBytes) != errHistoryBusy {
		t.Fatal("node limit")
	}
	if !slow.disconnecting.Load() || fast.disconnecting.Load() || other.disconnecting.Load() {
		t.Fatal("wrong client disconnected")
	}
}

func TestReceivingClientIsNotDisconnected(t *testing.T) {
	const message = 100 << 10
	for _, tc := range []struct {
		name  string
		pages int // messages waiting
		takes int // messages received by the client
		idle  time.Duration
		stays bool
	}{
		{"steady phone", 200, 20, 0, true},
		{"trickle", 200, 5, 0, false},
		{"stalled", 200, 0, 0, false},
		{"nothing to win", 5, 0, 0, true},
		{"small but dead", 5, 0, 2 * historyIdle, false},
	} {
		l := testLedger(t)
		client := &Session{proto: GRPC, sid: "client", hangup: make(chan struct{})}
		var queue []*ServerComMessage
		for range tc.pages {
			r := l.open(client)
			msg := &ServerComMessage{Data: &MsgServerData{Content: json.RawMessage(make([]byte, message))}, history: r}
			if err := l.add(r, historySize(nil, msg.Data.Content)); err != nil {
				t.Fatal(tc.name, err)
			}
			queue = append(queue, msg)
		}
		// The wait began long ago. The replies at the end of the queue are as old.
		c := l.clients[historyKey{sess: client}]
		c.since, c.last = time.Now().Add(-2*historyStall), time.Now().Add(-tc.idle)
		for _, msg := range queue[:tc.takes] {
			client.written(msg)
		}
		fillers := 0
		for ; l.add(l.open(&Session{proto: GRPC, sid: fmt.Sprint(fillers)}), 20<<20) == nil; fillers++ {
		}
		if fillers == 0 {
			t.Fatal("the node limit was not reached by others")
		}
		if client.disconnecting.Load() == tc.stays {
			t.Errorf("%s: disconnected=%v", tc.name, tc.stays)
		}
	}
}

func TestLargeReplyAfterSmallOnes(t *testing.T) {
	l := testLedger(t)
	client := &Session{proto: GRPC, sid: "client", hangup: make(chan struct{})}
	if l.add(l.open(client), 1000) != nil {
		t.Fatal("small reply")
	}
	c := l.clients[historyKey{sess: client}]
	c.since = time.Now().Add(-2 * historyStall)
	if l.add(l.open(client), 20<<20) != nil {
		t.Fatal("large reply")
	}
	if c.stalled() {
		t.Fatal("blamed for the time before the large reply")
	}
}

// Run with -race: a request may be on its way while the session is evicted.
func TestEvictionDuringRequests(t *testing.T) {
	testLedger(t)
	old := globals.sessionStore
	defer func() { globals.sessionStore = old }()
	globals.sessionStore = &SessionStore{lru: list.New(), lifeTime: time.Hour, sessCache: map[string]*Session{}}
	for i := range 300 {
		s, _ := globals.sessionStore.NewSession(httptest.NewRecorder(), fmt.Sprint(i))
		s.uid = types.Uid(7)
		left := make(chan *ClientComMessage, 8)
		s.addSub("grpFirst", &Subscription{done: left})
		var topics atomic.Int32
		topics.Store(1)
		var requests sync.WaitGroup
		for n := range 3 {
			requests.Go(func() {
				// The same as readOnce and dispatchRaw with a {sub}.
				s.lock.Lock()
				defer s.lock.Unlock()
				if atomic.LoadInt32(&s.terminating) > 0 {
					return
				}
				s.inflightReqs.Add(1)
				requests.Go(func() {
					s.addSub(fmt.Sprint(n), &Subscription{done: left})
					topics.Add(1)
					s.inflightReqs.Done()
				})
			})
		}
		globals.sessionStore.EvictUser(s.uid, "")
		requests.Wait()
		for range topics.Load() {
			select {
			case <-left:
			case <-time.After(time.Second):
				t.Fatal("still attached to a topic")
			}
		}
	}
}

func TestEvictedPollReturnsMemory(t *testing.T) {
	l := testLedger(t)
	old := globals.sessionStore
	defer func() { globals.sessionStore = old }()
	globals.sessionStore = &SessionStore{lru: list.New(), lifeTime: time.Hour, sessCache: map[string]*Session{}}
	s, _ := globals.sessionStore.NewSession(httptest.NewRecorder(), "poll")
	s.uid = types.Uid(7)
	left := make(chan *ClientComMessage, 1)
	s.addSub("grpOne", &Subscription{done: left})
	if err := l.add(l.open(s), 1000); err != nil {
		t.Fatal(err)
	}
	globals.sessionStore.EvictUser(s.uid, "")
	select {
	case <-left:
	case <-time.After(time.Second):
		t.Fatal("still attached to the topic")
	}
	if l.total != 0 {
		t.Fatal("memory not returned", l.total)
	}
	if len(s.stop) != 1 {
		t.Fatal("the reason is lost")
	}
}

func TestHistoryRequestSlots(t *testing.T) {
	s := &Session{send: make(chan any, 100)}
	get := func(i int, topic string) bool {
		return s.beginHistory(&ClientComMessage{Id: fmt.Sprint(i), Original: topic})
	}
	for i := range historyRequestLimit {
		if !get(i, "grpOne") {
			t.Fatal("refused", i)
		}
	}
	if get(100, "grpOne") {
		t.Fatal("not limited")
	}
	if ctrl := (<-s.send).(*ServerComMessage).Ctrl; ctrl.Code != 503 || ctrl.Id != "100" {
		t.Fatal("not a retryable response", ctrl)
	}
	// The subscription has succeeded, its history is still to come.
	s.written(NoErr("0", "grpOne", time.Now()))
	if get(100, "grpOne") {
		t.Fatal("finished too early")
	}
	<-s.send
	s.written(NoErrDeliveredParams("0", "grpOne", time.Now(), map[string]any{"what": "data", "count": 1}))
	s.written(ErrServiceUnavailableExplicitTs("1", "grpOne", time.Now(), time.Now()))
	if !get(8, "grpTwo") || !get(9, "grpTwo") || get(10, "grpTwo") {
		t.Fatal("answers not counted")
	}
	// The topic is gone together with the requests.
	s.presTermDirect([]string{"grpOne"})
	for i := range historyRequestLimit - 2 {
		if !get(20+i, "grpOne") {
			t.Fatal("lost requests still counted")
		}
	}
	for i := range s.historyReqs.open {
		s.historyReqs.open[i].at = time.Now().Add(-2 * historyRequestTimeout)
	}
	if !get(50, "grpOne") || len(s.historyReqs.open) != 1 {
		t.Fatal("unanswered requests never expire")
	}
}

func historyOf(count, size int) []types.Message {
	rows := make([]types.Message, count)
	for i := range rows {
		rows[i] = types.Message{SeqId: count - i, Content: json.RawMessage(`"` + string(make([]byte, size)) + `"`)}
	}
	return rows
}

func TestHistoryReplyIsAccounted(t *testing.T) {
	l := testLedger(t)
	h := TopicTestHelper{}
	h.setUp(t, 1, types.TopicCatGrp, "grpLarge", true)
	defer h.tearDown()
	s := &Session{proto: WEBSOCK, sid: "client", uid: h.uids[0], send: make(chan any, 20)}
	get := func(id string) {
		h.topic.replyGetData(s, h.uids[0], false, nil, &ClientComMessage{Id: id, Original: "grpLarge", AsUser: h.uids[0].UserId()})
	}
	// The adapter reports rows as it reads them and stops when told to.
	h.mm.EXPECT().GetAll("grpLarge", h.uids[0], gomock.Any()).DoAndReturn(func(_ string, _ types.Uid, opts *types.QueryOpt) ([]types.Message, error) {
		rows := historyOf(100, 128<<10)
		for i := range rows {
			if err := opts.Admit(&rows[i]); err != nil {
				return nil, err
			}
		}
		return rows, nil
	}).Times(4)
	get("1")
	get("2")
	held := l.total
	get("3")
	if l.total != held || held < 200*(128<<10) || held > historyClientBytes {
		t.Fatal("wrong amount held", l.total, held)
	}
	var codes []int
	for len(s.send) > 0 {
		switch v := (<-s.send).(type) {
		case []*ServerComMessage:
			for _, m := range v {
				s.written(m)
			}
		case *ServerComMessage:
			codes = append(codes, v.Ctrl.Code)
		}
	}
	if fmt.Sprint(codes) != "[208 208 503]" {
		t.Fatal(codes)
	}
	if l.total != 0 || len(l.clients) != 0 {
		t.Fatal("memory not returned", l.total)
	}
	get("4")
	if l.total == 0 {
		t.Fatal("repeated request refused")
	}
	s.terminating = 1
	l.close(s)

	// Adapters which know nothing about the limit.
	s = &Session{proto: WEBSOCK, sid: "other", send: make(chan any, 20)}
	h.mm.EXPECT().GetAll("grpLarge", h.uids[0], gomock.Any()).Return(historyOf(5, 1000), nil)
	get("5")
	if l.total < 5000 {
		t.Fatal("not accounted", l.total)
	}
	h.mm.EXPECT().GetAll("grpLarge", h.uids[0], gomock.Any()).Return(historyOf(historyReplyBytes>>20+1, 1<<20), nil)
	for len(s.send) > 0 {
		<-s.send
	}
	get("6")
	if ctrl := (<-s.send).(*ServerComMessage).Ctrl; ctrl.Code != 413 {
		t.Fatal(ctrl)
	}
	h.mm.EXPECT().GetAll("grpLarge", h.uids[0], gomock.Any()).Return(nil, errors.New("offline"))
	get("7")
	if ctrl := (<-s.send).(*ServerComMessage).Ctrl; ctrl.Code != 500 {
		t.Fatal(ctrl)
	}
}

func TestProxyRefusesHistory(t *testing.T) {
	testCluster(t)
	l := testLedger(t)
	client := &Session{proto: WEBSOCK, sid: "client", send: make(chan any, 8)}
	globals.sessionStore.sessCache["client"] = client
	proxy := &Topic{name: "grpTest", isProxy: true, sessions: map[*Session]perSessionData{}}
	timer := time.NewTimer(time.Hour)
	part := func(more bool) {
		big := &ServerComMessage{Data: &MsgServerData{Content: json.RawMessage(make([]byte, 8<<20))}}
		proxy.proxyMasterResponse(&ClusterResp{OrigSid: "client", OrigReqType: ProxyReqMeta, Batch: []*ServerComMessage{big}, More: more}, timer)
	}
	ctrl := func(id string) {
		proxy.proxyMasterResponse(&ClusterResp{OrigSid: "client", OrigReqType: ProxyReqMeta, SrvMsg: NoErrDeliveredParams(id, "grpTest", time.Now(), map[string]any{"what": "data"})}, timer)
	}
	for _, id := range []string{"1", "2"} {
		part(true)
		part(false)
		ctrl(id)
	}
	if len(client.send) != 3 {
		t.Fatal("queued", len(client.send))
	}
	if len((<-client.send).([]*ServerComMessage)) != 2 {
		t.Fatal("first reply incomplete")
	}
	if c := (<-client.send).(*ServerComMessage).Ctrl; c.Code != 208 {
		t.Fatal(c)
	}
	if c := (<-client.send).(*ServerComMessage).Ctrl; c.Code != 503 || c.Id != "2" {
		t.Fatal("a missing reply was confirmed", c)
	}
	if len(proxy.history) != 0 || l.total > 17<<20 {
		t.Fatal("refused reply kept", l.total)
	}

	other := &Session{proto: WEBSOCK, sid: "client", send: make(chan any, 8)}
	globals.sessionStore.sessCache["client"] = other
	held := l.total
	part(true)
	if l.total == held {
		t.Fatal("incomplete reply not accounted")
	}
	proxy.dropHistory()
	if l.total != held || len(proxy.history) != 0 {
		t.Fatal("incomplete reply kept after the link was lost")
	}
}

func TestMuxReturnsHistoryMemory(t *testing.T) {
	testCluster(t)
	l := testLedger(t)
	peer := &busyPeer{refusals: 2}
	n, mux := muxTo(t, peer, 4)
	send := func(mux *Session) {
		remote := &Session{proto: PROXY, sid: "client", multi: mux, proxyReq: ProxyReqMeta}
		reply := l.open(remote)
		msg := &ServerComMessage{Data: &MsgServerData{Content: "text"}, history: reply}
		if err := l.add(reply, historySize(nil, "text")); err != nil || !remote.queueOutBatch([]*ServerComMessage{msg}) {
			t.Fatal("not queued", err)
		}
	}
	send(mux)
	if l.total == 0 {
		t.Fatal("not accounted")
	}
	go n.sendReplies()
	eventually(t, "accepted reply is still accounted", func() bool { l.lock.Lock(); defer l.lock.Unlock(); return l.total == 0 })
	// Nobody serves this one.
	_, idle := muxTo(t, peer, 4)
	send(idle)
	if l.total == 0 {
		t.Fatal("not accounted")
	}
	idle.finishMux()
	if l.total != 0 {
		t.Fatal("memory lost with the session")
	}
}
