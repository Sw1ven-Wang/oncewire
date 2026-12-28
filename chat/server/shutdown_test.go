package main

import (
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tinode/chat/server/store/types"
)

func TestDefaultShutdownWithSlowHTTP(t *testing.T) {
	c, h := testCluster(t)
	old, shutting := globals.lifecycle, globals.shuttingDown.Load()
	t.Cleanup(func() { globals.lifecycle = old; globals.shuttingDown.Store(shutting) })
	globals.lifecycle = &nodeLifecycle{}
	c.inbound = new(net.TCPListener)
	c.fo.done = make(chan bool, 1)
	c.nodes["c"].done = make(chan bool)
	h.routeCli = make(chan *ClientComMessage, 1)
	h.shutdown = make(chan chan<- bool)
	req := masterRequest(c, ProxyReqBroadcast, "grpActive")
	req.CliMsg = &ClientComMessage{Id: "x", Pub: &MsgClientPub{}}
	mux := http.NewServeMux()
	entered, release := make(chan struct{}), make(chan struct{})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
	})
	stop, done := make(chan bool), make(chan error, 1)
	path := filepath.Join(t.TempDir(), "http.sock")
	go func() { done <- listenAndServe("unix:"+path, mux, nil, stop) }()
	eventually(t, "listening", globals.lifecycle.started.Load)
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	<-entered
	close(stop)
	// Shutdown closes the listening socket before waiting for this handler.
	eventually(t, "listener closed", func() bool { _, err := os.Stat(path); return os.IsNotExist(err) })
	serving(c)
	var rejected bool
	if err := c.TopicMaster(req, &rejected); err != nil || rejected || len(h.routeCli) != 1 {
		t.Error("forwarded publish rejected while HTTP was still draining", err)
	}
	close(release)
	ack := <-h.shutdown
	if len(h.routeCli) > 0 {
		<-h.routeCli
	}
	// Once the hub receives the stop request no new item may arrive in its queue.
	if err := c.TopicMaster(req, &rejected); err != nil || !rejected || len(h.routeCli) != 0 {
		t.Error("forwarded publish admitted after hub stop", err)
	}
	ack <- true
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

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
