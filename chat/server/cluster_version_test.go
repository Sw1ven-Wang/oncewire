package main

import (
	"net"
	"net/rpc"
	"testing"
	"time"
)

func TestLegacyPingCannotJoin(t *testing.T) {
	c, _ := testCluster(t)
	c.fo = nil
	c.listenOn = "127.0.0.1:6589"
	for _, n := range c.nodes {
		n.done = make(chan bool)
		n.address = "invalid"
	}
	c.start()
	defer c.shutdown()
	conn, err := net.DialTimeout("tcp", c.listenOn, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cli := rpc.NewClient(conn)
	defer cli.Close()
	ping := &ClusterPing{Node: "b", Generation: 1, Fingerprint: 2, Signature: c.ring.Load().Signature()}
	if err = boundedCall(cli, "Cluster.Ping", ping, new(bool)); err == nil {
		t.Error("unnegotiated Ping acknowledged")
	}
	if c.linkTo("b") != (clusterLink{}) {
		t.Error("legacy peer changed incoming identity")
	}
}
