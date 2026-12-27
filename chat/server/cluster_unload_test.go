package main

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/tinode/chat/server/store/types"
)

// masterRequest is a request from node "b" as this node's master side sees it.
func masterRequest(c *Cluster, kind ProxyReqType, topic string) *ClusterReq {
	n := c.nodes["b"]
	n.connected, n.generation, n.peerGeneration, n.fingerprint = true, 1, 1, 1
	n.msess, n.done = map[string]struct{}{}, make(chan bool)
	return &ClusterReq{Node: "b", Generation: 1, Fingerprint: 1, Signature: c.ring.Load().Signature(), ReqType: kind,
		RcptTo: topic, Sess: &ClusterSess{Sid: "remote", Uid: 7, UserAgent: "ua/1"}}
}

// serving grants this node a lease with all topics reloaded.
func serving(c *Cluster) {
	for _, n := range c.nodes {
		c.recordAck(n, c.ring.Load().Signature(), time.Now(), true)
	}
	settle(c)
	c.lease.fenceDone.Store(c.lease.fenceWant.Load())
}

func TestLateSessionUpdate(t *testing.T) {
	for _, kind := range []ProxyReqType{ProxyReqMeUserAgent, ProxyReqBgSession} {
		c, h := testCluster(t)
		req := masterRequest(c, kind, "usrLate")
		serving(c)
		// The topic is being loaded: its channels are not complete yet.
		topic := &Topic{name: "usrLate", cat: types.TopicCatMe}
		topic.markPaused(true)
		h.topicPut(topic.name, topic)

		var rejected bool
		if err := c.TopicMaster(req, &rejected); err != nil || !rejected {
			t.Errorf("%d: late update accepted: %v", kind, err)
		}
		if len(globals.sessionStore.sessCache) != 0 || len(c.nodes["b"].msess) != 0 {
			t.Errorf("%d: late update started a multiplexing session", kind)
		}

		// The same while somebody else on that node is joining.
		msid := "usrLate-b-1-1"
		globals.sessionStore.sessCache[msid] = &Session{proto: MULTIPLEX, sid: msid, clnode: c.nodes["b"], send: make(chan any, 4)}
		rejected = false
		if err := c.TopicMaster(req, &rejected); err != nil || !rejected {
			t.Errorf("%d: update accepted by a topic without a queue: %v", kind, err)
		}

		topic.supd = make(chan *sessionUpdate, 1)
		topic.markPaused(false)
		rejected = false
		if err := c.TopicMaster(req, &rejected); err != nil || rejected || len(topic.supd) != 1 {
			t.Errorf("%d: regular update lost: %v", kind, err)
		}
	}
}

func TestUnloadWaitsForEveryTopic(t *testing.T) {
	c, h := testCluster(t)
	stuck := &Topic{name: "grpStuck", exit: make(chan *shutDown, 1), done: make(chan struct{})}
	h.topicPut(stuck.name, stuck)
	c.fence()
	<-h.fence
	h.unloadMasters()
	// The lease lapses again. The topic is not in the table anymore.
	c.fence()
	<-h.fence
	h.unloadMasters()
	time.Sleep(50 * time.Millisecond)
	if !c.fenced() {
		t.Fatal("resumed while a topic of the first unload is running")
	}
	close(stuck.done)
	eventually(t, "still fenced", func() bool { return !c.fenced() })
	time.Sleep(50 * time.Millisecond)
	if c.fenced() || c.lease.fenceDone.Load() != 2 || len(h.fence) != 0 {
		t.Fatal("completion went backwards or caused another unload")
	}
}

func TestStuckUnloadStopsNode(t *testing.T) {
	c, h := testCluster(t)
	stopped := make(chan string, 1)
	var online atomic.Bool
	oldLimit, oldStop, oldProbe := unloadTimeout, stopNode, databaseResponds
	unloadTimeout, stopNode, databaseResponds = 20*time.Millisecond, func(reason string) { stopped <- reason }, online.Load
	defer func() { unloadTimeout, stopNode, databaseResponds = oldLimit, oldStop, oldProbe }()
	stuck := &Topic{name: "grpStuck", exit: make(chan *shutDown, 1), done: make(chan struct{})}
	h.topicPut(stuck.name, stuck)
	c.fence()
	<-h.fence
	h.unloadMasters()
	// A restart does not help while the database is down.
	time.Sleep(100 * time.Millisecond)
	if len(stopped) != 0 || !c.fenced() {
		t.Fatal("terminated without a database")
	}
	online.Store(true)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("node keeps refusing service")
	}
	if !c.fenced() {
		t.Fatal("served with a topic still running")
	}
}

func TestSysIsLoadedAgain(t *testing.T) {
	c, h := testCluster(t)
	c.rehash([]string{"a"})
	go h.loadSys(c)
	// The database is not available for the first attempt.
	for range 2 {
		select {
		case join := <-h.join:
			if join.RcptTo != "sys" {
				t.Fatal(join.RcptTo)
			}
		case <-time.After(2 * sysRetryMin):
			t.Fatal("not retried")
		}
	}
	sys := &Topic{name: "sys"}
	sys.markLoaded()
	h.topicPut("sys", sys)
	time.Sleep(sysRetryMin)
	eventually(t, "retries do not stop", func() bool { return !h.sysLoading.Load() })
}

func TestReconnectWithinLease(t *testing.T) {
	c, _ := testCluster(t)
	b, other := c.nodes["b"], c.nodes["c"]
	other.connected = true
	if b.critical() {
		t.Fatal("the other peer makes a majority")
	}
	other.connected = false
	if !b.critical() {
		t.Fatal("no majority without this link")
	}
	for attempt := range 20 {
		if d := reconnectDelay(attempt, true); d > clusterLease/2 {
			t.Fatalf("attempt %d after %v", attempt, d)
		}
	}
}
