package main

import (
	"net"
	"net/rpc"
	"sync"
	"testing"
	"time"
)

func TestDistinctTermNotifications(t *testing.T) {
	s := &Session{send: make(chan any, 3)}
	topics := []string{"grpOne", "grpTwo", "me"}
	s.presTermDirect(topics)
	for _, name := range topics {
		p := (<-s.send).(*ServerComMessage).Pres
		if p.Src != name || p.Topic != "me" || p.What != "term" {
			t.Errorf("want %s got %+v", name, p)
		}
	}
}

func TestRestartDropsProxySubscription(t *testing.T) {
	oldHub, oldCluster := globals.hub, globals.cluster
	defer func() { globals.hub, globals.cluster = oldHub, oldCluster }()
	h := &Hub{topics: &sync.Map{}}
	globals.hub = h
	client, peer := net.Pipe()
	defer peer.Close()
	node := &ClusterNode{name: "peer", fingerprint: 1, connected: true, endpoint: rpc.NewClient(client), reconnecting: true}
	defer node.endpoint.Close()
	c := &Cluster{nodes: map[string]*ClusterNode{"peer": node}}
	c.rehash([]string{"peer"})
	globals.cluster = c
	topic := &Topic{name: "grpOne", masterNode: "peer", masterLink: c.linkTo("peer"), isProxy: true, sessions: map[*Session]perSessionData{}, masterReset: make(chan struct{}, 4), done: make(chan struct{}), exit: make(chan *shutDown)}
	s := &Session{send: make(chan any, 4), subs: map[string]*Subscription{topic.name: {}}}
	topic.sessions[s] = perSessionData{uid: 1}
	h.topicPut(topic.name, topic)
	var unused bool
	if err := c.Ping(&ClusterPing{Node: "peer", Fingerprint: 2}, &unused); err != nil {
		t.Fatal(err)
	}
	if node.connected {
		t.Error("stale endpoint remains connected")
	}
	// Run only after Ping to ensure it never directly mutates the session map.
	if len(topic.masterReset) > 0 {
		<-topic.masterReset
		topic.syncMaster(time.NewTimer(time.Hour))
	}
	if s.getSub(topic.name) != nil || len(topic.sessions) != 0 || len(s.send) != 1 {
		t.Fatal("stale proxy subscription or missing term")
	}
	c.Ping(&ClusterPing{Node: "peer", Fingerprint: 2}, &unused)
	if len(topic.masterReset) != 0 {
		t.Fatal("duplicate invalidation")
	}
}

type recoveryPeer struct {
	entered chan int
	release chan struct{}
}

func (p *recoveryPeer) TopicProxy(msg *ClusterResp, _ *bool) error {
	if msg.SrvMsg.Data != nil {
		p.entered <- 1
		<-p.release
	} else {
		p.entered <- 2
	}
	return nil
}
func (p *recoveryPeer) TopicMaster(req *ClusterReq, rejected *bool) error {
	*rejected = req.CliMsg.Id == "reject"
	return nil
}
func recoveryNode(t *testing.T, p *recoveryPeer) *ClusterNode { return peerNode(t, p) }

// peerNode connects a node to the given implementation of the cluster RPCs.
func peerNode(t *testing.T, p any) *ClusterNode {
	server := rpc.NewServer()
	if err := server.RegisterName("Cluster", p); err != nil {
		t.Fatal(err)
	}
	client, peer := net.Pipe()
	go server.ServeConn(peer)
	endpoint := rpc.NewClient(client)
	t.Cleanup(func() { endpoint.Close(); peer.Close() })
	return &ClusterNode{endpoint: endpoint, connected: true, p2mSender: newForwardQueue(16)}
}

func TestProxyForwardResult(t *testing.T) {
	old := globals.cluster
	globals.cluster = &Cluster{}
	defer func() { globals.cluster = old }()
	for _, mode := range []string{"offline", "reject", "accepted"} {
		n := recoveryNode(t, &recoveryPeer{})
		n.connected = mode != "offline"
		s := &Session{send: make(chan any, 10)}
		for _, kind := range []ProxyReqType{ProxyReqJoin, ProxyReqMeta, ProxyReqBroadcast, ProxyReqLeave} {
			msg := &ClientComMessage{Id: mode, Original: "grpOne", sess: s}
			if kind == ProxyReqBroadcast {
				msg.Pub = &MsgClientPub{}
			}
			n.p2mSender.push(&ClusterReq{ReqType: kind, CliMsg: msg})
		}
		n.done = make(chan bool)
		close(n.done)
		n.p2mSenderLoop()
		expected := 4
		if mode == "accepted" {
			expected = 0
		}
		if len(s.send) != expected {
			t.Errorf("%s: got %d replies want %d", mode, len(s.send), expected)
		}
		for len(s.send) > 0 {
			ctrl := (<-s.send).(*ServerComMessage).Ctrl
			if ctrl.Code != 503 || ctrl.Id != mode {
				t.Fatal(ctrl)
			}
		}
	}
}

func TestProxyHistoryOrdering(t *testing.T) {
	p := &recoveryPeer{entered: make(chan int, 2), release: make(chan struct{})}
	n := recoveryNode(t, p)
	s := &Session{proto: MULTIPLEX, clnode: n, send: make(chan any, 2)}
	s.send <- &ServerComMessage{Data: &MsgServerData{SeqId: 1}}
	s.send <- &ServerComMessage{Ctrl: &MsgServerCtrl{Code: 208}}
	done := make(chan struct{})
	go func() { s.clusterWriteLoop("grpOne"); close(done) }()
	select {
	case first := <-p.entered:
		if first != 1 {
			t.Error("ctrl overtook data")
		}
	case <-time.After(time.Second):
		t.Error("no data")
	}
	select {
	case <-p.entered:
		t.Error("ctrl dispatched before data accepted")
	case <-time.After(50 * time.Millisecond):
	}
	close(p.release)
	<-done
	select {
	case second := <-p.entered:
		if second != 2 {
			t.Error("missing trailing ctrl")
		}
	default:
		t.Error("trailing ctrl lost")
	}
}

func TestRehashExitNotifiesProxySessions(t *testing.T) {
	// The exit and invalidation channels can become ready together.
	old := globals.cluster
	globals.cluster = nil
	defer func() { globals.cluster = old }()
	s := &Session{send: make(chan any, 1), detach: make(chan string, 1), subs: map[string]*Subscription{"grpTest": {}}}
	topic := &Topic{name: "grpTest", isProxy: true, sessions: map[*Session]perSessionData{s: {uid: 1}}, done: make(chan struct{}), exit: make(chan *shutDown, 1)}
	topic.exit <- &shutDown{reason: StopRehashing}
	topic.runProxy(&Hub{})
	if s.getSub(topic.name) != nil || len(s.send) != 1 || (<-s.send).(*ServerComMessage).Pres.Src != topic.name {
		t.Fatal("exit lost term notification")
	}
}
