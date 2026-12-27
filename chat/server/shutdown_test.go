package main

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/tinode/chat/server/store/types"
)

func TestShutdownNeverBecomesStandalone(t *testing.T) {
	for _, active := range []bool{false, true} {
		c, _ := testCluster(t)
		c.inbound = new(net.TCPListener)
		c.fo.done = make(chan bool, 1)
		for _, n := range c.nodes {
			n.done = make(chan bool)
		}
		if active {
			serving(c)
		}
		c.shutdown()
		// A topic may still hold a request when the peer sockets close.
		topic := &Topic{cat: types.TopicCatSys}
		if _, err := topic.checkWrite(&ClientComMessage{}, 0); err == nil {
			t.Error("shutdown authorized a queued write")
		}
		if globals.cluster.leaseHeld() || !globals.cluster.isPartitioned() {
			t.Error("shutdown authorized a broadcast")
		}
	}
}

func TestShutdownDuringTopicInitialization(t *testing.T) {
	h := &Hub{topics: &sync.Map{}, shutdown: make(chan chan<- bool)}
	topic := &Topic{exit: make(chan *shutDown, 1), done: make(chan struct{})}
	h.topicPut("loading", topic)
	go h.run()
	done := make(chan bool)
	h.shutdown <- done
	<-topic.exit
	// initTopic exits directly when it sees the shutdown flag.
	close(topic.done)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("hub waited for an unstarted topic loop")
	}
}
