package main

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tinode/chat/server/logs"
)

// clusterLeaseState tracks how long this node may act as a master, and whether
// it has to reload its topics before doing so again.
type clusterLeaseState struct {
	lock sync.Mutex
	// A majority confirmed this node's ownership map until this moment.
	until time.Time
	// Unloads requested and completed. The node is fenced while they differ.
	fenceWant, fenceDone atomic.Uint64
	// When this node switched to its current ownership map.
	adopted atomic.Pointer[time.Time]
}

func (l *clusterLeaseState) adoptedAt() time.Time {
	if at := l.adopted.Load(); at != nil {
		return *at
	}
	return time.Time{}
}

// recordAck stores a peer's confirmation. The lease runs from the moment the
// ping was sent: a process may be suspended between the reply and this call.
//
// Service can resume after a loss of quorum only through here, so this is where
// a gap is detected. The fence goes up before the acknowledgement is visible.
func (c *Cluster) recordAck(n *ClusterNode, signature string, sent time.Time, match bool) {
	ack := &peerAck{at: sent}
	if match {
		// The peer may have confirmed another map until now, but not after this.
		ack.signature, ack.since = signature, time.Now()
		if last := n.lastAck.Load(); last != nil && last.signature == signature && sent.Sub(last.at) < clusterLease {
			ack.since = last.since
		}
	}
	if c == nil || c.fo == nil {
		n.lastAck.Store(ack)
		return
	}
	c.lease.lock.Lock()
	defer c.lease.lock.Unlock()
	now := time.Now()
	if until := c.leaseExpiry(n, ack); until.After(now) && until.After(c.lease.until) {
		if now.After(c.lease.until) {
			c.fence()
		}
		c.lease.until = until
	}
	n.lastAck.Store(ack)
}

// leaseExpiry is the end of the lease given the latest confirmations of the
// current ownership map, with ack replacing the previous one from the peer.
func (c *Cluster) leaseExpiry(peer *ClusterNode, ack *peerAck) time.Time {
	signature := c.ring.Load().Signature()
	var acks []time.Time
	for _, n := range c.nodes {
		last := n.lastAck.Load()
		if n == peer {
			last = ack
		}
		if last != nil && last.signature == signature {
			acks = append(acks, last.at)
		}
	}
	// Together with this node the peers must be a majority.
	needed := (len(c.nodes) + 1) / 2
	if len(acks) < needed {
		return time.Time{}
	}
	slices.SortFunc(acks, func(a, b time.Time) int { return b.Compare(a) })
	return acks[needed-1].Add(clusterLease)
}

// leaseHeld reports that no other node could have taken over the topics loaded
// here. Unlike isPartitioned it stays true while a new map is being adopted.
func (c *Cluster) leaseHeld() bool {
	if c != nil && c.stopped.Load() {
		return false
	}
	if c == nil || c.fo == nil {
		return true
	}
	c.lease.lock.Lock()
	held := time.Now().Before(c.lease.until)
	c.lease.lock.Unlock()
	return held && !c.fenced()
}

// fence stops serving until the hub has unloaded every topic mastered here.
func (c *Cluster) fence() {
	c.lease.fenceWant.Add(1)
	logs.Warn.Println("cluster: ownership was not confirmed continuously, reloading local topics")
	if h := globals.hub; h != nil {
		select {
		case h.fence <- struct{}{}:
		default:
		}
	}
}

// unloaded records completion of an unload. Unloads may complete in any order.
func (l *clusterLeaseState) unloaded(request uint64) {
	for {
		done := l.fenceDone.Load()
		if request <= done || l.fenceDone.CompareAndSwap(done, request) {
			return
		}
	}
}

func (c *Cluster) fenced() bool {
	return c.lease.fenceWant.Load() != c.lease.fenceDone.Load()
}

// clusterLink identifies one incarnation of the connection to a peer, in both
// directions. Subscriptions do not outlive it.
type clusterLink struct {
	generation, peerGeneration uint64
	fingerprint                int64
}

func (c *Cluster) linkTo(name string) clusterLink {
	n := c.nodes[name]
	if n == nil {
		return clusterLink{}
	}
	n.lock.Lock()
	defer n.lock.Unlock()
	return clusterLink{n.generation, n.peerGeneration, n.fingerprint}
}

// forwardQueue holds requests from local proxy topics to one peer, in order.
// It is bounded, except that a leave is always accepted: every leave ends one
// existing subscription, and losing it would keep the user online forever.
type forwardQueue struct {
	lock  sync.Mutex
	items []*ClusterReq
	limit int
	wake  chan struct{}
}

func newForwardQueue(limit int) *forwardQueue {
	return &forwardQueue{limit: limit, wake: make(chan struct{}, 1)}
}

func (q *forwardQueue) push(req *ClusterReq) bool {
	q.lock.Lock()
	if req.ReqType != ProxyReqLeave && len(q.items) >= q.limit {
		q.lock.Unlock()
		return false
	}
	q.items = append(q.items, req)
	q.lock.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true
}

// pop is called by a single consumer. It returns nil once done is closed and
// the queue is empty.
func (q *forwardQueue) pop(done <-chan bool) *ClusterReq {
	for {
		q.lock.Lock()
		if len(q.items) > 0 {
			req := q.items[0]
			q.items[0] = nil
			q.items = q.items[1:]
			q.lock.Unlock()
			return req
		}
		q.lock.Unlock()
		select {
		case <-q.wake:
		case <-done:
			return nil
		}
	}
}
