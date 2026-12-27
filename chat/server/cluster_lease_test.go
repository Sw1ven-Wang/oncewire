package main

import (
	"container/list"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tinode/chat/server/store/types"
)

// testCluster installs a three-node cluster seen from node "a", which knows of
// no confirmations yet, along with a hub and a session store.
func testCluster(t *testing.T) (*Cluster, *Hub) {
	oldHub, oldCluster, oldStore := globals.hub, globals.cluster, globals.sessionStore
	t.Cleanup(func() { globals.hub, globals.cluster, globals.sessionStore = oldHub, oldCluster, oldStore })
	c := &Cluster{thisNodeName: "a", nodes: map[string]*ClusterNode{}, fo: &clusterFailover{activeNodes: []string{"a", "b", "c"}}}
	for _, name := range []string{"b", "c"} {
		c.nodes[name] = &ClusterNode{name: name, owner: c, p2mSender: newForwardQueue(16)}
	}
	c.rehash(nil)
	h := &Hub{topics: &sync.Map{}, join: make(chan *ClientComMessage, 4), fence: make(chan struct{}, 1)}
	globals.cluster, globals.hub = c, h
	globals.sessionStore = &SessionStore{lru: list.New(), sessCache: map[string]*Session{}}
	return c, h
}

func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timeout: ", what)
		}
	}
}

func TestLeaseGapRequiresReload(t *testing.T) {
	c, h := testCluster(t)
	b := c.nodes["b"]
	ack := func(sent time.Time) { c.recordAck(b, c.ring.Load().Signature(), sent, true) }

	ack(time.Now())
	if !c.fenced() || !c.isPartitioned() || c.leaseHeld() || len(h.fence) != 1 {
		t.Fatal("served topics loaded without a lease")
	}
	c.lease.fenceDone.Store(c.lease.fenceWant.Load())
	if !c.isPartitioned() {
		t.Fatal("served while the previous owner may hold a lease")
	}
	settle(c)
	if c.isPartitioned() || !c.leaseHeld() {
		t.Fatal("majority rejected")
	}
	ack(time.Now())
	if c.fenced() {
		t.Fatal("continuous lease caused a reload")
	}

	// The process was suspended: nobody has observed the loss of quorum.
	c.lease.until = time.Now().Add(-time.Millisecond)
	if c.leaseHeld() {
		t.Fatal("expired lease held")
	}
	// A reply to a ping sent before the suspension proves nothing.
	ack(time.Now().Add(-2 * clusterLease))
	if c.leaseHeld() || c.fenced() {
		t.Fatal("old reply renewed the lease")
	}
	ack(time.Now())
	if !c.fenced() || !c.isPartitioned() {
		t.Fatal("resumed with stale topics")
	}
}

func TestFenceUnloadsMasters(t *testing.T) {
	c, hub := testCluster(t)
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpStale", false)
	defer h.tearDown()
	globals.hub = hub

	local := &Session{sid: "local", send: make(chan any, 4), subs: map[string]*Subscription{h.topic.name: {}}}
	mux := &Session{proto: MULTIPLEX, sid: "grpStale-b-1-1", clnode: &ClusterNode{}, send: make(chan any, 4), subs: map[string]*Subscription{h.topic.name: {}}}
	h.topic.sessions[local] = perSessionData{uid: h.uids[0]}
	h.topic.sessions[mux] = perSessionData{muids: []types.Uid{h.uids[1]}}
	h.topic.exit = make(chan *shutDown, 1)
	h.topic.meta = make(chan *ClientComMessage, 1)
	// Must not be announced to members which may have been removed: any call
	// to the database fails the test.
	h.topic.uncertainSave = true
	proxy := &Topic{name: "grpProxy", isProxy: true, exit: make(chan *shutDown, 1), done: make(chan struct{})}
	hub.topicPut(h.topic.name, h.topic)
	hub.topicPut(proxy.name, proxy)

	c.fence()
	<-hub.fence
	hub.unloadMasters()
	if !c.fenced() {
		t.Error("resumed before the topic was gone")
	}
	go h.topic.run(hub)
	eventually(t, "still fenced", func() bool { return !c.fenced() })
	<-h.topic.done
	h.finish()
	if hub.topicGet(h.topic.name) != nil || hub.topicGet(proxy.name) == nil {
		t.Fatal("wrong topics unloaded")
	}
	if len(local.send) != 1 || (<-local.send).(*ServerComMessage).Pres.Src != h.topic.name || local.getSub(h.topic.name) != nil {
		t.Fatal("local client not told to rejoin")
	}
	if !mux.closing.Load() {
		t.Fatal("remote clients not told to rejoin")
	}
}

func TestPartitionedMasterRefuses(t *testing.T) {
	testCluster(t)
	var h TopicTestHelper
	h.setUp(t, 1, types.TopicCatGrp, "grpStale", true)
	defer h.tearDown()
	s, name, user := h.sessions[0], h.topic.name, h.uids[0].UserId()
	h.topic.lastID = 5
	// Requests which had been queued before the node lost its lease.
	h.topic.handleMeta(&ClientComMessage{Id: "get", Original: name, AsUser: user, sess: s, init: true, MetaWhat: constMsgMetaData, Get: &MsgClientGet{}})
	h.topic.handleMeta(&ClientComMessage{Id: "del", Original: name, AsUser: user, sess: s, init: true, MetaWhat: constMsgDelMsg, Del: &MsgClientDel{DelSeq: []MsgRange{{LowId: 1}}}})
	h.topic.registerSession(&ClientComMessage{Id: "sub", Original: name, AsUser: user, sess: s, init: true, Sub: &MsgClientSub{}})
	h.topic.handleClientMsg(&ClientComMessage{Id: "pub", Original: name, AsUser: user, sess: s, init: true, Pub: &MsgClientPub{Content: "x"}})
	h.topic.handleClientMsg(&ClientComMessage{Original: name, AsUser: user, sess: s, init: true, Note: &MsgClientNote{What: "read", SeqId: 1}})
	h.topic.handleLeaveRequest(&ClientComMessage{Id: "leave", Original: name, AsUser: user, sess: s, init: true, Leave: &MsgClientLeave{Unsub: true}}, s)
	h.finish()
	want := ErrClusterUnreachableReply(&ClientComMessage{}, time.Now()).Ctrl.Code
	if len(h.results[0].messages) != 5 {
		t.Fatalf("%d replies", len(h.results[0].messages))
	}
	for _, m := range h.results[0].messages {
		if ctrl := m.(*ServerComMessage).Ctrl; ctrl.Code != want {
			t.Errorf("%s: %d %s", ctrl.Id, ctrl.Code, ctrl.Text)
		}
	}
}

func TestForwardQueueKeepsLeaves(t *testing.T) {
	q := newForwardQueue(1)
	if !q.push(&ClusterReq{ReqType: ProxyReqJoin}) || q.push(&ClusterReq{ReqType: ProxyReqMeta}) {
		t.Fatal("limit not applied")
	}
	for range 3 {
		if !q.push(&ClusterReq{ReqType: ProxyReqLeave}) {
			t.Fatal("leave lost")
		}
	}
	done := make(chan bool)
	close(done)
	for _, want := range []ProxyReqType{ProxyReqJoin, ProxyReqLeave, ProxyReqLeave, ProxyReqLeave} {
		if req := q.pop(done); req == nil || req.ReqType != want {
			t.Fatal("order changed", req)
		}
	}
	if q.pop(done) != nil {
		t.Fatal("unexpected request")
	}
}

// busyPeer has no room for the first replies.
type busyPeer struct {
	lock     sync.Mutex
	refusals int
	got      []*ClusterResp
}

func (p *busyPeer) TopicProxy(msg *ClusterResp, _ *bool) error {
	p.lock.Lock()
	defer p.lock.Unlock()
	if p.refusals > 0 {
		p.refusals--
		return errProxyBusy
	}
	p.got = append(p.got, msg)
	return nil
}

func (p *busyPeer) received() []*ClusterResp {
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.got
}

func muxTo(t *testing.T, peer any, queue int) (*ClusterNode, *Session) {
	n := peerNode(t, peer)
	n.replies = make(chan *Session, 8)
	n.done = make(chan bool)
	t.Cleanup(func() { close(n.done) })
	mux := &Session{proto: MULTIPLEX, sid: "grpTest-b-1-1", proxiedTopic: "grpTest", clnode: n, send: make(chan any, queue), subs: map[string]*Subscription{}}
	return n, mux
}

func TestHistoryWaitsForBusyProxy(t *testing.T) {
	testCluster(t)
	peer := &busyPeer{refusals: 5}
	n, mux := muxTo(t, peer, 4)
	go n.sendReplies()
	remote := &Session{proto: PROXY, sid: "client", uid: 7, multi: mux, proxyReq: ProxyReqMeta}
	const count = 2*clusterBatchCount + 50
	history := make([]*ServerComMessage, count)
	for i := range history {
		history[i] = &ServerComMessage{Data: &MsgServerData{SeqId: i + 1, Content: "text"}}
	}
	if !remote.queueOutBatch(history) || !remote.queueOut(NoErrDeliveredParams("req", "grpTest", time.Now(), nil)) {
		t.Fatal("history does not fit")
	}
	eventually(t, "replies lost", func() bool { return len(peer.received()) >= 4 })
	if !linked(n) {
		t.Fatal("a busy proxy cut the link")
	}

	client := &Session{proto: WEBSOCK, sid: "client", send: make(chan any, 4)}
	globals.sessionStore.sessCache["client"] = client
	proxy := &Topic{name: "grpTest", isProxy: true, sessions: map[*Session]perSessionData{}}
	for _, msg := range peer.received() {
		proxy.proxyMasterResponse(msg, time.NewTimer(time.Hour))
	}
	if len(client.send) != 2 || len(proxy.history) != 0 {
		t.Fatalf("history takes %d places in the client's queue", len(client.send)-1)
	}
	batch := (<-client.send).([]*ServerComMessage)
	if len(batch) != count {
		t.Fatalf("got %d messages", len(batch))
	}
	for i, m := range batch {
		if m.Data.SeqId != i+1 {
			t.Fatal("order changed at ", i)
		}
	}
	if ctrl := (<-client.send).(*ServerComMessage).Ctrl; ctrl == nil || ctrl.Id != "req" {
		t.Fatal("completion overtook the history")
	}
}

func TestLargeHistoryIsSplit(t *testing.T) {
	_, mux := muxTo(t, &busyPeer{}, 1)
	remote := &Session{proto: PROXY, sid: "client", multi: mux, proxyReq: ProxyReqMeta}
	big := string(make([]byte, clusterBatchBytes/2))
	var history []*ServerComMessage
	for range 5 {
		history = append(history, &ServerComMessage{Data: &MsgServerData{Content: map[string]any{"txt": big}}, sess: remote})
	}
	parts := mux.clusterBatch(history, "grpTest")
	total := 0
	for i, part := range parts {
		total += len(part.Batch)
		if part.More != (i < len(parts)-1) || len(part.Batch) != 1 || part.OrigSid != "client" {
			t.Fatalf("part %d: %d messages, more %v", i, len(part.Batch), part.More)
		}
	}
	if total != 5 {
		t.Fatal(total)
	}
}

func TestMuxOverflowResetsItsProxyOnly(t *testing.T) {
	c, _ := testCluster(t)
	peer := &busyPeer{}
	n, mux := muxTo(t, peer, 1)
	globals.sessionStore.sessCache[mux.sid] = mux
	mux.queueOut(&ServerComMessage{Data: &MsgServerData{SeqId: 1}})
	if mux.queueOut(&ServerComMessage{Data: &MsgServerData{SeqId: 2}}) {
		t.Fatal("overflow not reported")
	}
	go n.sendReplies()
	eventually(t, "proxy not told", func() bool { return len(peer.received()) == 2 })
	if got := peer.received(); got[0].SrvMsg == nil || !got[1].Reset {
		t.Fatal("queued message lost")
	}
	eventually(t, "session leaked", func() bool { return globals.sessionStore.Get(mux.sid) == nil })
	if !linked(n) {
		t.Fatal("overflow cut the link")
	}

	// At the proxy: channel readers are served by the same session.
	full := &Session{sid: "full", send: make(chan any, 4), subs: map[string]*Subscription{"grpTest": {}}}
	reader := &Session{sid: "reader", send: make(chan any, 4), subs: map[string]*Subscription{"grpTest": {}}}
	proxy := &Topic{name: "grpTest", xoriginal: "grpTest", cat: types.TopicCatGrp, isProxy: true, sessions: map[*Session]perSessionData{full: {uid: 1}, reader: {uid: 2, isChanSub: true}}}
	c.rehash([]string{"b"})
	proxy.proxyMasterResponse(&ClusterResp{Reset: true, ResetChan: true}, time.NewTimer(time.Hour))
	if len(proxy.sessions) != 1 || len(reader.send) != 1 || (<-reader.send).(*ServerComMessage).Pres.Src != "chnTest" {
		t.Fatal("wrong sessions dropped")
	}
	proxy.sessions[reader] = perSessionData{uid: 2, isChanSub: true}
	proxy.proxyMasterResponse(&ClusterResp{Reset: true}, time.NewTimer(time.Hour))
	if len(proxy.sessions) != 0 || len(full.send) != 1 || len(reader.send) != 1 {
		t.Fatal("clients not told to rejoin")
	}
	queued := c.nodes["b"].p2mSender.items
	if len(queued) != 1 || queued[0].ReqType != ProxyReqLeave || queued[0].CliMsg.Original != "chnTest" {
		t.Fatal("reader remains attached at the master")
	}
}

// The queue of replies may be full of packets from the former master.
func TestMasterChangeWithFullQueue(t *testing.T) {
	c, h := testCluster(t)
	c.rehash([]string{"b"})
	attached := &Session{sid: "attached", send: make(chan any, 4), subs: map[string]*Subscription{"grpMoved": {}}}
	joining := &Session{sid: "joining", send: make(chan any, 4), subs: map[string]*Subscription{}}
	globals.sessionStore.sessCache["joining"] = joining
	topic := &Topic{name: "grpMoved", xoriginal: "grpMoved", cat: types.TopicCatGrp, isProxy: true, masterNode: "b", masterLink: c.linkTo("b"),
		masterReset: make(chan struct{}, 1), proxy: make(chan *ClusterResp, 1), exit: make(chan *shutDown), done: make(chan struct{}),
		sessions: map[*Session]perSessionData{attached: {uid: 1}}}
	h.topicPut(topic.name, topic)
	topic.proxy <- &ClusterResp{Node: "b", OrigSid: "joining", OrigReqType: ProxyReqJoin, SrvMsg: NoErr("join", topic.name, time.Now())}

	c.rehash([]string{"c"})
	c.resetProxies()
	go topic.runProxy(h)
	eventually(t, "no term", func() bool { return len(attached.send) == 1 && len(topic.proxy) == 0 && len(topic.masterReset) == 0 })
	topic.exit <- &shutDown{}
	<-topic.done
	if topic.masterNode != "c" {
		t.Fatal("stale master ", topic.masterNode)
	}
	if len(topic.sessions) != 0 || joining.getSub(topic.name) != nil || attached.getSub(topic.name) != nil {
		t.Fatal("attached to the former master")
	}
}

func TestVanishedSessionLeavesMaster(t *testing.T) {
	c, _ := testCluster(t)
	c.rehash([]string{"b"})
	topic := &Topic{name: "grpTest", xoriginal: "grpTest", cat: types.TopicCatGrp, isProxy: true, sessions: map[*Session]perSessionData{}}
	reply := NoErr("join", topic.name, time.Now())
	reply.uid = 7
	topic.proxyMasterResponse(&ClusterResp{OrigSid: "gone", OrigReqType: ProxyReqJoin, OrigBackground: true, SrvMsg: reply}, time.NewTimer(time.Hour))
	queued := c.nodes["b"].p2mSender.items
	if len(queued) != 1 || queued[0].ReqType != ProxyReqLeave || queued[0].Sess.Sid != "gone" || queued[0].Sess.Uid != 7 || !queued[0].Sess.Background {
		t.Fatal("user stays online at the master")
	}

	// The client has left while its history was on the way.
	s := &Session{sid: "left", send: make(chan any, 4), subs: map[string]*Subscription{}}
	globals.sessionStore.sessCache["left"] = s
	topic.proxyMasterResponse(&ClusterResp{OrigSid: "left", OrigReqType: ProxyReqJoin, SrvMsg: NoErrDeliveredParams("join", topic.name, time.Now(), nil)}, time.NewTimer(time.Hour))
	if len(topic.sessions) != 0 || len(s.send) != 1 {
		t.Fatal("attached again by a trailing reply")
	}
}

func TestManyTermsFitTheQueue(t *testing.T) {
	const count = 300
	s := &Session{proto: WEBSOCK, send: make(chan any, sendQueueLimit+32)}
	var topics sync.WaitGroup
	for range count {
		topics.Go(func() { s.presTermDirect([]string{"grpTest"}) })
	}
	topics.Wait()
	if len(s.send) > sendQueueLimit/2 {
		t.Fatalf("queue length %d", len(s.send))
	}
	got := 0
	for timeout := time.After(2 * time.Second); got < count; {
		select {
		case item := <-s.send:
			if batch, ok := item.([]*ServerComMessage); ok {
				got += len(batch)
			} else {
				got++
			}
		case <-timeout:
			t.Fatalf("%d of %d delivered", got, count)
		}
	}
}

func TestRequestsWaitForReplies(t *testing.T) {
	s := &Session{send: make(chan any, sendQueueLimit+32)}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-s.send:
				time.Sleep(50 * time.Microsecond)
			case <-stop:
				return
			}
		}
	}()
	// A burst of requests, each refused at once.
	for i := range 1000 {
		s.awaitSendQueue()
		if !s.queueOut(&ServerComMessage{}) || len(s.send) > sendQueueLimit {
			t.Fatal("queue limit exceeded by reply ", i)
		}
	}
}

func TestReconnectDelay(t *testing.T) {
	for range 100 {
		if d := reconnectDelay(0, false); d < 0 || d >= clusterDefaultReconnectTime/2 {
			t.Fatal("first attempt after ", d)
		}
		for attempt, full := range []time.Duration{200, 400, 800, 1600, 1600} {
			full *= time.Millisecond
			if d := reconnectDelay(attempt+1, false); d < full/2 || d >= full {
				t.Fatal(attempt+1, d)
			}
		}
		if d := reconnectDelay(1<<20, false); d < clusterMaxReconnectTime/2 || d >= clusterMaxReconnectTime {
			t.Fatal(d)
		}
	}
}

func TestFailoverSettings(t *testing.T) {
	for _, test := range []struct {
		heartbeat, vote, fail int
		ok                    bool
	}{
		{100, 8, 16, true},
		{250, 8, 5, false}, // 750ms, exactly the lease
		{251, 8, 6, true},
		{100, 8, 5, false},
		{0, 8, 16, false},
		{100, 0, 16, false},
		{5000, 8, 1, false},
	} {
		config := clusterFailoverConfig{Enabled: true, Heartbeat: test.heartbeat, VoteAfter: test.vote, NodeFailAfter: test.fail}
		if err := config.validate(); (err == nil) != test.ok {
			t.Errorf("%+v: %v", config, err)
		}
	}
}

func TestStaleGenerationCutsLink(t *testing.T) {
	n := peerNode(t, stalePeer{})
	n.call("Cluster.TopicProxy", &ClusterResp{}, new(bool))
	if linked(n) {
		t.Fatal("generation mismatch needs a new handshake")
	}
}

type stalePeer struct{}

func (stalePeer) TopicProxy(*ClusterResp, *bool) error { return errStaleGeneration }
func (stalePeer) Ping(*ClusterPing, *bool) error       { return errors.New("unused") }
