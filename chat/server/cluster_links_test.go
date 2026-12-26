package main

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tinode/chat/server/store/types"
)

// refusingPeer answers every request with a business error.
type refusingPeer struct{}

func (refusingPeer) TopicProxy(*ClusterResp, *bool) error { return errors.New("queue full") }
func (refusingPeer) TopicMaster(*ClusterReq, *bool) error { return errors.New("queue full") }
func (refusingPeer) Route(*ClusterRoute, *bool) error     { return errors.New("queue full") }
func (refusingPeer) Health(*ClusterHealth, *bool) error   { return errors.New("queue full") }

func linked(n *ClusterNode) bool {
	n.lock.Lock()
	defer n.lock.Unlock()
	return n.connected
}

// Only the transport decides whether a link is healthy. A peer that answers,
// even with an error, is reachable.
func TestBusinessErrorKeepsLink(t *testing.T) {
	n := peerNode(t, refusingPeer{})
	if err := n.call("Cluster.Route", &ClusterRoute{}, new(bool)); err == nil {
		t.Fatal("peer error lost")
	}
	if !linked(n) {
		t.Fatal("a full queue at the peer cut the link")
	}
}

func TestLocalOverflowKeepsLink(t *testing.T) {
	n := peerNode(t, refusingPeer{})
	n.routes = make(chan peerRequest)
	if n.route(&ClusterRoute{}) == nil {
		t.Error("route accepted into a full queue")
	}
	if !linked(n) {
		t.Fatal("a full route queue cut the link")
	}
	mux := &Session{proto: MULTIPLEX, clnode: n, send: make(chan any, 1), stop: make(chan any, 1), subs: map[string]*Subscription{}}
	mux.queueOut(&ServerComMessage{Data: &MsgServerData{SeqId: 1}})
	if mux.queueOut(&ServerComMessage{Data: &MsgServerData{SeqId: 2}}) {
		t.Error("overflow reported as delivered")
	}
	if !linked(n) {
		t.Fatal("one overflowing session cut the link")
	}
}

// The link may drop while a join is still being processed by the topic.
func TestLateJoinDoesNotReviveMux(t *testing.T) {
	oldStore := globals.sessionStore
	defer func() { globals.sessionStore = oldStore }()
	globals.sessionStore = &SessionStore{sessCache: map[string]*Session{}}
	h := TopicTestHelper{}
	h.setUp(t, 2, types.TopicCatGrp, "grpTest", false)
	defer h.tearDown()
	n := peerNode(t, refusingPeer{})
	mux := &Session{proto: MULTIPLEX, sid: "grpTest-b-1", clnode: n, send: make(chan any, 4), stop: make(chan any, 1), subs: map[string]*Subscription{}}
	mux.finishMux()
	uid := h.uids[1]
	remote := &Session{proto: PROXY, sid: "remote", uid: uid, multi: mux, proxyReq: ProxyReqJoin}
	h.topic.registerSession(&ClientComMessage{Id: "join", Original: h.topic.name, AsUser: uid.UserId(), sess: remote, init: true, Sub: &MsgClientSub{Topic: h.topic.name}})
	stopped := !h.topic.killTimer.Stop()
	h.finish()
	if len(h.topic.sessions) != 0 || h.topic.perUser[uid].online != 0 {
		t.Fatalf("ghost session: attached %d online %d", len(h.topic.sessions), h.topic.perUser[uid].online)
	}
	if stopped {
		t.Fatal("empty topic will never unload")
	}
}

// Only the peer's outgoing direction dropped: it says hello again over a new
// connection while our own link stays up. What we hosted for it is gone.
func TestPeerGenerationReleasesItsSessions(t *testing.T) {
	oldHub, oldStore := globals.hub, globals.sessionStore
	defer func() { globals.hub, globals.sessionStore = oldHub, oldStore }()
	globals.hub = &Hub{topics: &sync.Map{}}
	globals.sessionStore = &SessionStore{sessCache: map[string]*Session{}}
	n := peerNode(t, refusingPeer{})
	n.fingerprint, n.peerGeneration = 7, 1
	unreg := make(chan *ClientComMessage, 1)
	mux := &Session{proto: MULTIPLEX, sid: "grpTest-b-1", clnode: n, send: make(chan any, 4), stop: make(chan any, 1), subs: map[string]*Subscription{"grpTest": {done: unreg}}}
	globals.sessionStore.sessCache[mux.sid] = mux
	n.msess = map[string]struct{}{mux.sid: {}}
	c := &Cluster{nodes: map[string]*ClusterNode{"b": n}}
	if err := c.Ping(&ClusterPing{Node: "b", Fingerprint: 7, Generation: 2}, new(bool)); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-unreg:
		if msg.sess != mux {
			t.Fatal("wrong session released")
		}
	case <-time.After(time.Second):
		t.Fatal("sessions of the lost connection are still attached")
	}
	if !linked(n) {
		t.Fatal("the two directions keep resetting each other")
	}
}
