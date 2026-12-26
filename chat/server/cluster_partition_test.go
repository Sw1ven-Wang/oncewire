package main

import (
	"net"
	"net/rpc"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/store/types"
)

func TestStalledPeerTimeout(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	n := &ClusterNode{connected: true, endpoint: rpc.NewClient(a), reconnecting: true}
	done := make(chan error, 1)
	go func() { done <- n.call("Cluster.Health", &ClusterHealth{}, new(bool)) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("no timeout")
		}
	case <-time.After(time.Second):
		b.Close()
		<-done
		t.Fatal("blocked RPC write")
	}
}

func TestPeerQueueOverflow(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	n := &ClusterNode{connected: true, endpoint: rpc.NewClient(a), reconnecting: true, p2mSender: newForwardQueue(0)}
	if n.proxyToMasterAsync(&ClusterReq{}) == nil {
		t.Fatal("queue accepted")
	}
	// Only this request fails: a full queue says nothing about the peer.
	if !linked(n) {
		t.Fatal("overflow cut the link")
	}
	if n.proxyToMasterAsync(&ClusterReq{ReqType: ProxyReqLeave}) != nil {
		t.Fatal("leave lost")
	}
}

func TestMinorityRejectsWrites(t *testing.T) {
	c := &Cluster{thisNodeName: "a", nodes: map[string]*ClusterNode{"b": {}, "c": {}}, fo: &clusterFailover{activeNodes: []string{"a", "b", "c"}}}
	c.rehash(nil)
	c.nodes["b"].lastAck.Store(&peerAck{at: time.Now(), signature: "stale"})
	if !c.isPartitioned() {
		t.Fatal("accepted different ownership map")
	}
	c.nodes["b"].lastAck.Store(&peerAck{at: time.Now(), signature: c.ring.Load().Signature()})
	if c.isPartitioned() {
		t.Fatal("majority rejected")
	}
	c.nodes["b"].lastAck.Store(&peerAck{at: time.Now().Add(-time.Second), signature: c.ring.Load().Signature()})
	if !c.isPartitioned() {
		t.Fatal("stale ring admitted isolated writer")
	}
}

func TestSameProcessReconnect(t *testing.T) {
	old := globals.hub
	defer func() { globals.hub = old }()
	globals.hub = &Hub{topics: &sync.Map{}}
	topic := &Topic{name: "grpRetry", masterNode: "b", isProxy: true, masterReset: make(chan struct{}, 3)}
	globals.hub.topicPut(topic.name, topic)
	c := &Cluster{nodes: map[string]*ClusterNode{"b": {fingerprint: 3}}}
	ping := &ClusterPing{Node: "b", Fingerprint: 3, Generation: 2}
	for range 2 {
		c.Ping(ping, new(bool))
	}
	if len(topic.masterReset) != 1 {
		t.Fatalf("invalidation events: %d", len(topic.masterReset))
	}
}

func TestRecoverBeforeTopicUnload(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpRetry", true)
	defer h.tearDown()
	h.mm.EXPECT().SaveNumbered(gomock.Any(), gomock.Any(), true, gomock.Any()).Return(types.MessageSaveResult{}, types.ErrInternal)
	h.topic.handleClientMsg(&ClientComMessage{Id: "lost", Original: h.topic.name, AsUser: h.uids[0].UserId(), sess: h.sessions[0], Pub: &MsgClientPub{Content: "old", Head: map[string]any{clientMessageIDHeader: "retry-1234567890"}}})
	h.tt.EXPECT().Get(h.topic.name).Return(&types.Topic{SeqId: 1}, nil)
	h.mm.EXPECT().GetAll(h.topic.name, types.ZeroUid, gomock.Any()).Return([]types.Message{{SeqId: 1, From: h.uids[0].String(), Content: "old"}}, nil)
	h.tt.EXPECT().UpdateSubCnt(h.topic.name).Return(nil)
	h.topic.handleTopicTermination(&shutDown{})
	h.finish()
	if h.topic.announcedID != 1 {
		t.Fatal("lost pending broadcast")
	}
}

func TestIsolatedCandidateDoesNotAdvanceTerm(t *testing.T) {
	c := &Cluster{thisNodeName: "a", nodes: map[string]*ClusterNode{"b": {}, "c": {}}, fo: &clusterFailover{activeNodes: []string{"a", "b", "c"}, term: 5, heartBeat: time.Millisecond}}
	c.electLeader()
	if c.fo.term != 5 {
		t.Fatal("minority advanced the term")
	}
}

func TestPeerScheduleIsolation(t *testing.T) {
	slow := &ClusterNode{replies: make(chan *Session, 16), done: make(chan bool)}
	defer close(slow.done)
	healthy := &ClusterNode{replies: make(chan *Session, 1)}
	done := make(chan struct{})
	go func() {
		for range 20 {
			(&Session{clnode: slow}).scheduleClusterWriteLoop()
		}
		(&Session{clnode: healthy}).scheduleClusterWriteLoop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("stalled peer blocked scheduler")
	}
	if len(healthy.replies) != 1 || len(slow.replies) != 16 {
		t.Fatal("unbounded or shared queue")
	}
}

func TestPeerWorkersWithBlockedReplies(t *testing.T) {
	blocked := &recoveryPeer{entered: make(chan int, 20), release: make(chan struct{})}
	live := &recoveryPeer{entered: make(chan int, 1)}
	var workers sync.WaitGroup
	start := func(peer *recoveryPeer) *ClusterNode {
		n := recoveryNode(t, peer)
		n.replies = make(chan *Session, 32)
		n.done = make(chan bool)
		for range 5 {
			workers.Go(n.sendReplies)
		}
		return n
	}
	slow, healthy := start(blocked), start(live)
	defer func() {
		close(blocked.release)
		close(slow.done)
		close(healthy.done)
		workers.Wait()
	}()
	enqueue := func(n *ClusterNode, m *ServerComMessage) {
		s := &Session{proto: MULTIPLEX, clnode: n, send: make(chan any, 1)}
		if !s.queueOut(m) {
			t.Fatal("enqueue failed")
		}
	}
	for range 20 {
		enqueue(slow, &ServerComMessage{Data: &MsgServerData{SeqId: 1}})
	}
	for range 5 {
		select {
		case <-blocked.entered:
		case <-time.After(150 * time.Millisecond):
			t.Fatal("slow workers did not enter RPC")
		}
	}
	enqueue(healthy, &ServerComMessage{Ctrl: &MsgServerCtrl{Code: 208}})
	select {
	case <-live.entered:
	case <-time.After(150 * time.Millisecond):
		t.Fatal("healthy peer starved")
	}
}

func TestIdleUnloadDefersOnReadError(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpRetry", true)
	defer h.tearDown()
	h.topic.uncertainSave = true
	h.tt.EXPECT().Get(h.topic.name).Return(nil, types.ErrInternal)
	hub := &Hub{unreg: make(chan *topicUnreg, 1)}
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	h.topic.killTimer.Stop()
	h.topic.handleTopicTimeout(hub, "", nil, timer)
	defer h.finish()
	if len(hub.unreg) != 0 || !h.topic.uncertainSave || !h.topic.killTimer.Stop() {
		t.Fatal("evicted before reconciliation")
	}
}
