package main

import (
	"testing"
	"time"
)

// The leader's map changed and changed back while this node kept the old one.
func TestReturnedMapReloadsOnce(t *testing.T) {
	for _, lapsed := range []bool{false, true} {
		c, h := testCluster(t)
		c.fo.heartBeat, c.fo.term, c.fo.leader = time.Hour, 1, "b"
		c.fo.healthCheck = make(chan *ClusterHealth)
		c.fo.done = make(chan bool)
		stopped := make(chan struct{})
		go func() { c.run(); close(stopped) }()
		own := c.ring.Load().Signature()
		c.fo.healthCheck <- &ClusterHealth{Leader: "b", Term: 1, Signature: "other", Nodes: []string{"b", "c"}}
		// Accepted once the previous one has been processed.
		c.fo.healthCheck <- &ClusterHealth{Leader: "b", Term: 0, Signature: own}
		if lapsed {
			c.recordAck(c.nodes["b"], own, time.Now(), true)
		}
		c.fo.healthCheck <- &ClusterHealth{Leader: "b", Term: 1, Signature: own}
		c.fo.done <- true
		<-stopped
		if got := c.lease.fenceWant.Load(); got != 1 || len(h.fence) != 1 {
			t.Errorf("lease lapsed %v: %d reloads", lapsed, got)
		}
	}
}
