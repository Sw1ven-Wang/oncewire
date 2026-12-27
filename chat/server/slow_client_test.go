package main

import (
	"container/list"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tinode/chat/server/store/types"
)

func testSessions(t *testing.T) *SessionStore {
	old := globals.sessionStore
	t.Cleanup(func() { globals.sessionStore = old })
	globals.sessionStore = &SessionStore{lru: list.New(), lifeTime: time.Hour, sessCache: map[string]*Session{}}
	return globals.sessionStore
}

func (ss *SessionStore) count() int {
	ss.lock.Lock()
	defer ss.lock.Unlock()
	return len(ss.sessCache)
}

// dialSession connects a WebSocket client which reads nothing to a running session.
func dialSession(t *testing.T, sid string) (*Session, *websocket.Conn) {
	t.Helper()
	accepted := make(chan *Session, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		s, _ := globals.sessionStore.NewSession(ws, sid)
		go s.writeLoop()
		go s.readLoop()
		accepted <- s
	}))
	client, _, err := websocket.DefaultDialer.Dial(strings.Replace(server.URL, "http", "ws", 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })
	return <-accepted, client
}

func onlineTopic(name string, sessions ...*Session) *Topic {
	topic := &Topic{name: name, xoriginal: name, cat: types.TopicCatGrp, status: topicStatusLoaded,
		sessions: map[*Session]perSessionData{}, perUser: map[types.Uid]perUserData{},
		unreg: make(chan *ClientComMessage, 256), done: make(chan struct{}), killTimer: time.NewTimer(time.Hour)}
	for _, s := range sessions {
		s.addSub(name, &Subscription{done: topic.unreg})
		topic.sessions[s] = perSessionData{uid: s.uid}
		topic.perUser[s.uid] = perUserData{modeWant: types.ModeCFull, modeGiven: types.ModeCFull, online: 1}
	}
	return topic
}

// The client must learn that it has missed something: the whole connection goes,
// not one of its subscriptions, and nothing of it stays behind.
func TestFullQueueEndsConnection(t *testing.T) {
	testLedger(t)
	store := testSessions(t)
	oldHub := globals.hub
	defer func() { globals.hub = oldHub }()
	globals.hub = &Hub{topics: &sync.Map{}, routeSrv: make(chan *ServerComMessage, 100)}
	s, client := dialSession(t, "slow")
	s.uid = types.Uid(7)
	first, second := onlineTopic("grpFirst", s), onlineTopic("grpSecond", s)
	if err := historyMemory.add(historyMemory.open(s), 1000); err != nil {
		t.Fatal(err)
	}
	logged := captureMessageLogs(t)

	// Large enough to fill the buffers of the sockets.
	msg := &ServerComMessage{Data: &MsgServerData{Topic: "grpFirst", Content: "secret" + strings.Repeat("x", 64<<10)}}
	start := time.Now()
	for i := 0; i < 5*sendQueueLimit && !s.disconnecting.Load(); i++ {
		first.broadcastToSessions(msg)
	}
	if !s.disconnecting.Load() {
		t.Fatal("still connected with a full queue")
	}
	if spent := time.Since(start); spent > 5*time.Second {
		t.Fatal("the topic was held up by the client", spent)
	}
	// One topic only learns about it from the session, same as the other.
	for _, topic := range []*Topic{first, second} {
		select {
		case leave := <-topic.unreg:
			topic.unregisterSession(leave)
		case <-time.After(5 * time.Second):
			t.Fatal("still attached to", topic.name)
		}
		if len(topic.sessions) != 0 || topic.perUser[s.uid].online != 0 {
			t.Fatal("subscription left behind", topic.name)
		}
	}
	eventually(t, "session kept", func() bool { return store.count() == 0 })
	if historyMemory.total != 0 {
		t.Fatal("history is still accounted", historyMemory.total)
	}
	if s.bkgTimer.Stop() {
		t.Fatal("timer still running")
	}
	client.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		if _, _, err := client.ReadMessage(); err != nil {
			if e, ok := err.(interface{ Timeout() bool }); ok && e.Timeout() {
				t.Fatal("the client has not been told")
			}
			break
		}
	}
	if n := strings.Count(logged.String(), "disconnecting a slow client"); n != 1 {
		t.Fatalf("%d log lines", n)
	}
	if out := logged.String(); !strings.Contains(out, "sid='slow'") || !strings.Contains(out, "reason=") ||
		!strings.Contains(out, "queue=") || strings.Contains(out, "secret") {
		t.Fatal("bad log line")
	}
}

// {ctrl} and {meta} replies, single and in batches, on every kind of connection.
func TestRepliesToFullQueue(t *testing.T) {
	sends := map[string]func(*Session) bool{
		"ctrl":  func(s *Session) bool { return s.queueOut(NoErr("1", "grpOne", time.Now())) },
		"meta":  func(s *Session) bool { return s.queueOut(&ServerComMessage{Meta: &MsgServerMeta{Id: "1"}}) },
		"bytes": func(s *Session) bool { return s.queueOutBytes([]byte("0")) },
		"batch": func(s *Session) bool { return s.queueOutBatch([]*ServerComMessage{{Data: &MsgServerData{}}}) },
	}
	for name, send := range sends {
		t.Run("grpc "+name, func(t *testing.T) {
			s := &Session{proto: GRPC, sid: "grpc", send: make(chan any, 1), hangup: make(chan struct{})}
			if !send(s) || send(s) || send(s) {
				t.Fatal("overflow not reported")
			}
			select {
			case <-s.hangup:
			default:
				t.Fatal("still connected")
			}
		})
		t.Run("long poll "+name, func(t *testing.T) {
			testLedger(t)
			store := testSessions(t)
			s, _ := store.NewSession(httptest.NewRecorder(), "poll")
			topic := onlineTopic("grpOne", s)
			for i := 0; send(s); i++ {
				if i > 2*sendQueueLimit {
					t.Fatal("no limit")
				}
			}
			select {
			case <-topic.unreg:
			case <-time.After(time.Second):
				t.Fatal("still attached")
			}
			<-s.stop
			if store.count() != 0 {
				t.Fatal("the next poll will find the session and miss messages")
			}
		})
	}
}

// One message per poll: messages over the limit used to disappear one by one.
func TestLongPollOverLimit(t *testing.T) {
	testLedger(t)
	store := testSessions(t)
	s, _ := store.NewSession(httptest.NewRecorder(), "poll")
	for range sendQueueLimit + 2 {
		s.queueOut(&ServerComMessage{Data: &MsgServerData{}})
	}
	s.writeOnce(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	eventually(t, "message lost without ending the session", func() bool { return store.count() == 0 })
	// The last step of the cleanup.
	<-s.stop
}

// The reply arrives from the master of the topic at the node of the client.
func TestProxyReplyToFullQueue(t *testing.T) {
	testCluster(t)
	s := &Session{proto: GRPC, sid: "client", uid: 7, send: make(chan any, 1), hangup: make(chan struct{}), subs: map[string]*Subscription{}}
	globals.sessionStore.sessCache["client"] = s
	proxy := onlineTopic("grpOne", s)
	proxy.isProxy = true
	proxy.modeWantUnion, proxy.modeGivenUnion = types.ModeCFull, types.ModeCFull
	timer := time.NewTimer(time.Hour)
	reply := func() {
		proxy.proxyMasterResponse(&ClusterResp{OrigSid: "client", OrigReqType: ProxyReqMeta, SrvMsg: NoErr("1", "grpOne", time.Now())}, timer)
	}
	reply()
	reply()
	select {
	case <-s.hangup:
	default:
		t.Fatal("reply lost, still connected")
	}

	other := &Session{proto: GRPC, sid: "other", uid: 7, send: make(chan any), hangup: make(chan struct{}), subs: map[string]*Subscription{}}
	proxy = onlineTopic("grpOne", other)
	proxy.isProxy = true
	proxy.handleProxyBroadcast(&ServerComMessage{Data: &MsgServerData{SeqId: 1}})
	select {
	case <-other.hangup:
	default:
		t.Fatal("broadcast lost, still connected")
	}
}

// Topic A waits for the lock of the session, the session waits for topic B, and
// the other way round with another session: two topics would block each other.
func TestEndingSessionDoesNotBlockTopics(t *testing.T) {
	s := &Session{subs: map[string]*Subscription{}}
	stuck := make(chan *ClientComMessage)
	s.addSub("grpStuck", &Subscription{done: stuck, supd: make(chan *sessionUpdate)})
	for _, end := range []func(){s.unsubAll, s.onBackgroundTimer} {
		go end()
		time.Sleep(20 * time.Millisecond)
		free := make(chan struct{})
		go func() { s.delSub("grpOther"); s.getSub("grpOther"); close(free) }()
		select {
		case <-free:
		case <-time.After(time.Second):
			t.Fatal("another topic waits for the one which is stuck")
		}
	}
}

func TestDetachDoesNotBlock(t *testing.T) {
	s := &Session{proto: WEBSOCK, subs: map[string]*Subscription{}, detach: make(chan string, 1), stop: make(chan any, 1)}
	s.addSub("grpOne", &Subscription{})
	s.addSub("grpTwo", &Subscription{})
	done := make(chan struct{})
	go func() {
		s.detachSession("grpOne")
		s.detachSession("grpTwo")
		s.stopSession([]byte("bye"))
		s.stopSession(nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("blocked by a client which does not read")
	}
	if s.getSub("grpTwo") != nil || string((<-s.stop).([]byte)) != "bye" {
		t.Fatal("request lost")
	}
}

func joinRequest(s *Session) *ClientComMessage {
	s.inflightReqs.Add(1)
	return &ClientComMessage{Id: "join", Original: "grpIdle", RcptTo: "grpIdle", AsUser: s.uid.UserId(), sess: s, init: true,
		Sub: &MsgClientSub{Topic: "grpIdle"}, Timestamp: time.Now()}
}

func answered(t *testing.T, s *Session, id string) {
	t.Helper()
	select {
	case m := <-s.send:
		if ctrl := m.(*ServerComMessage).Ctrl; ctrl == nil || ctrl.Id != id || ctrl.Code != 503 {
			t.Fatal("unexpected reply", ctrl)
		}
	case <-time.After(time.Second):
		t.Fatal("the client waits forever")
	}
	idle := make(chan struct{})
	go func() { s.inflightReqs.Wait(); close(idle) }()
	select {
	case <-idle:
	case <-time.After(time.Second):
		t.Fatal("the connection accepts no more requests and never ends")
	}
}

// The hub passes a {sub} to the topic just before it processes the idle timeout.
func TestJoinDuringIdleUnload(t *testing.T) {
	for _, proxy := range []bool{false, true} {
		var h TopicTestHelper
		h.setUp(t, 1, types.TopicCatGrp, "grpIdle", false)
		h.tt.EXPECT().UpdateSubCnt("grpIdle").AnyTimes()
		s := test_makeSession(types.Uid(7))
		topic := h.topic
		topic.isProxy = proxy
		topic.reg, topic.exit = make(chan *ClientComMessage, 4), make(chan *shutDown, 1)
		topic.unreg, topic.clientMsg, topic.meta = make(chan *ClientComMessage, 4), make(chan *ClientComMessage, 4), make(chan *ClientComMessage, 4)
		topic.markDeleted()
		topic.reg <- joinRequest(s)
		if proxy {
			topic.exit <- &shutDown{}
			// Either of the two may be picked first.
			topic.runProxy(&Hub{})
		} else {
			topic.handleTopicTermination(&shutDown{})
		}
		answered(t, s, "join")
		h.finish()
		h.tearDown()
	}
}

// The {sub} was processed and answered, then the idle timeout which was already underway.
func TestAttachedDuringIdleUnload(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 1, types.TopicCatGrp, "grpIdle", true)
	defer h.tearDown()
	h.tt.EXPECT().UpdateSubCnt("grpIdle")
	h.sessions[0].addSub("grpIdle", &Subscription{})
	h.topic.handleTopicTermination(&shutDown{})
	h.finish()
	if len(h.results[0].messages) != 1 || h.results[0].messages[0].(*ServerComMessage).Pres.What != "term" {
		t.Fatal("the client believes it is subscribed", h.results[0].messages)
	}
	if h.sessions[0].getSub("grpIdle") != nil {
		t.Fatal("cannot join again")
	}
}

// The master is loading the topic from a slow database.
func TestProxyWaitsForJoin(t *testing.T) {
	c, h := testCluster(t)
	c.rehash([]string{"b"})
	c.nodes["b"].p2mSender = newForwardQueue(16)
	h.unreg = make(chan *topicUnreg, 1)
	s := test_makeSession(types.Uid(7))
	topic := onlineTopic("grpIdle")
	topic.isProxy, topic.masterNode, topic.masterLink = true, "b", c.linkTo("b")
	topic.reg, topic.exit = make(chan *ClientComMessage, 4), make(chan *shutDown, 1)
	left := test_makeSession(types.Uid(8))
	left.subs, s.subs = map[string]*Subscription{}, map[string]*Subscription{}
	left.addSub("grpIdle", &Subscription{})
	topic.sessions[left] = perSessionData{uid: left.uid}
	go topic.runProxy(h)
	defer func() { topic.exit <- &shutDown{reason: StopShutdown}; <-topic.done }()
	topic.unreg <- &ClientComMessage{sess: left}
	time.Sleep(50 * time.Millisecond)
	topic.reg <- joinRequest(s)
	select {
	case <-h.unreg:
		t.Fatal("unloaded, the answer to the join has nowhere to go")
	case <-time.After(idleProxyTopicTimeout + 500*time.Millisecond):
	}
}

// Others leave or are refused while a join is on its way.
func TestProxyRemembersJoins(t *testing.T) {
	c, h := testCluster(t)
	c.rehash([]string{"b"})
	c.nodes["b"].p2mSender = newForwardQueue(16)
	h.unreg = make(chan *topicUnreg, 1)
	topic := onlineTopic("grpIdle")
	topic.isProxy, topic.masterNode, topic.masterLink = true, "b", c.linkTo("b")
	topic.reg, topic.exit = make(chan *ClientComMessage, 4), make(chan *shutDown, 1)
	topic.unreg, topic.proxy = make(chan *ClientComMessage, 4), make(chan *ClusterResp, 4)
	first, refused, waiting := test_makeSession(types.Uid(7)), test_makeSession(types.Uid(8)), test_makeSession(types.Uid(9))
	first.sid, refused.sid, waiting.sid = "first", "refused", "waiting"
	first.subs = map[string]*Subscription{}
	first.addSub("grpIdle", &Subscription{})
	topic.sessions[first] = perSessionData{uid: first.uid}
	go topic.runProxy(h)
	defer func() { topic.exit <- &shutDown{reason: StopShutdown}; <-topic.done }()
	topic.reg <- joinRequest(waiting)
	topic.reg <- joinRequest(refused)
	time.Sleep(50 * time.Millisecond)
	topic.unreg <- &ClientComMessage{sess: first}
	time.Sleep(50 * time.Millisecond)
	answer := func(sid string) {
		link := c.linkTo("b")
		topic.proxy <- &ClusterResp{Node: "b", Generation: link.peerGeneration, Fingerprint: link.fingerprint,
			ReqGeneration: link.generation, SrvMsg: ErrPermissionDenied("join", "grpIdle", types.TimeNow()),
			OrigSid: sid, OrigReqType: ProxyReqJoin}
	}
	answer("refused")
	select {
	case <-h.unreg:
		t.Fatal("unloaded, the answer to the join has nowhere to go")
	case <-time.After(idleProxyTopicTimeout + 500*time.Millisecond):
	}
	answer("waiting")
	select {
	case <-h.unreg:
	case <-time.After(idleProxyTopicTimeout + 500*time.Millisecond):
		t.Fatal("not unloaded without sessions")
	}
}

// Everything at this node goes through the hub.
func TestHubDoesNotWaitForTopic(t *testing.T) {
	h := &Hub{topics: &sync.Map{}}
	topic := onlineTopic("grpBusy")
	topic.setOwner(types.Uid(1))
	topic.meta = make(chan *ClientComMessage)
	h.topicPut(topic.name, topic)
	s := test_makeSession(types.Uid(7))
	var done atomic.Bool
	go func() {
		h.topicUnreg(s, topic.name, &ClientComMessage{Id: "del", Original: topic.name, AsUser: s.uid.UserId(), Del: &MsgClientDel{}}, StopDeleted)
		done.Store(true)
	}()
	eventually(t, "the hub is stuck", done.Load)
	if ctrl := (<-s.send).(*ServerComMessage).Ctrl; ctrl.Code != 503 || ctrl.Id != "del" {
		t.Fatal(ctrl)
	}
}

func TestIdleAfterPrivateDelete(t *testing.T) {
	for _, path := range []string{"meta", "leave"} {
		t.Run(path, func(t *testing.T) {
			h, hub, del := p2pForDeletion(t)
			defer h.tearDown()
			defer h.finish()
			delete(h.topic.sessions, h.sessions[1])
			p := h.topic.perUser[h.uids[1]]
			p.online = 0
			h.topic.perUser[h.uids[1]] = p
			s := h.sessions[0]
			s.addSub(h.topic.name, &Subscription{done: h.topic.unreg})
			h.topic.killTimer.Stop()
			h.ss.EXPECT().Delete(h.topic.name, h.uids[0]).Return(nil)
			if path == "meta" {
				del(0)
			} else {
				h.topic.unregisterSession(&ClientComMessage{Id: "leave", Leave: &MsgClientLeave{Unsub: true},
					init: true, sess: s, Original: h.uids[1].UserId(), AsUser: s.uid.UserId()})
			}
			if len(h.topic.sessions) != 0 || h.topic.subsCount() != 1 || hub.topicGet(h.topic.name) == nil || s.getSub(h.topic.name) != nil {
				t.Fatal("expected idle topic with one remaining member")
			}
			if !h.topic.killTimer.Stop() {
				t.Error("idle topic has no running timer")
			}
		})
	}
}

func TestIdleAfterFirstProxyJoinRejected(t *testing.T) {
	c, h := testCluster(t)
	c.rehash([]string{"b"})
	q := newForwardQueue(1)
	c.nodes["b"].p2mSender = q
	if !q.push(&ClusterReq{ReqType: ProxyReqMeta}) {
		t.Fatal("failed to fill queue")
	}
	h.unreg = make(chan *topicUnreg, 1)
	s := test_makeSession(types.Uid(7))
	topic := onlineTopic("grpIdle")
	topic.isProxy, topic.masterNode, topic.masterLink = true, "b", c.linkTo("b")
	topic.reg, topic.exit = make(chan *ClientComMessage, 4), make(chan *shutDown, 1)
	h.topicPut(topic.name, topic)
	go topic.runProxy(h)
	defer func() { topic.exit <- &shutDown{reason: StopShutdown}; <-topic.done }()
	topic.reg <- joinRequest(s)
	answered(t, s, "join")
	_ = q.pop(make(chan bool))
	select {
	case req := <-h.unreg:
		if req.rcptTo != topic.name {
			t.Fatal("unexpected topic", req.rcptTo)
		}
	case <-time.After(idleProxyTopicTimeout + 500*time.Millisecond):
		t.Fatal("empty proxy left running after first join was refused")
	}
}
