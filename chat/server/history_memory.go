package main

import (
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/store/types"
)

// History replies are the only packets whose size is chosen by the client: one
// request may produce megabytes. They are accounted for in bytes from the moment
// the rows are read until they are written to the client, or accepted by the
// cluster node the client is connected to. Everything over the limits is refused
// with a 503, which the client may repeat later.
const (
	// Unfinished history requests per client connection.
	historyRequestLimit = 8
	// A request without a response stops counting after this long.
	historyRequestTimeout = 15 * time.Second

	// Replies waiting for one client. Two pages of 100 messages of the maximum
	// size fit. The only reply of a client may be longer, up to historyReplyBytes.
	historyClientBytes = 32 << 20
	historyReplyBytes  = 64 << 20
	// Replies waiting at this node, all clients together.
	historyNodeBytes = 96 << 20
	// Clients waiting for no more than historySmallBytes may use this much on
	// top, so that a few clients with huge replies do not lock out the others.
	historySmallBytes  = 1 << 20
	historySpareBytes  = 32 << 20
	historyMessageCost = 512

	// A client which holds more than historySmallBytes is disconnected if it
	// stands in the way of other requests and in this time takes less than
	// historyProgress or 1/historyShare of what it holds: a trickle must not
	// pin the memory. Slow clients which keep receiving are left alone.
	historyStall    = 10 * time.Second
	historyProgress = 128 << 10
	historyShare    = 16
	// Others are disconnected only if there is nobody else to blame and they
	// have taken nothing at all for this long.
	historyIdle = 3 * historyStall
)

var (
	errHistoryBusy     = errors.New("history: too many replies are waiting")
	errHistoryTooLarge = errors.New("history: the reply is too large")
)

// historyKey identifies a client. At the master of a topic it's the multiplexing
// session and the ID of the session at the other node.
type historyKey struct {
	sess *Session
	sid  string
}

type historyClient struct {
	bytes   int
	replies map[*historyReply]struct{}
	// When the client last took historyProgress bytes, or started waiting, and
	// how much it has taken since.
	since time.Time
	taken int
	// When the client last took anything, or started waiting.
	last time.Time
}

// historyReply is the memory taken by one reply.
type historyReply struct {
	key   historyKey
	bytes int
	// The session is gone and everything has been returned.
	closed bool
}

type historyLedger struct {
	lock    sync.Mutex
	total   int
	clients map[historyKey]*historyClient
}

var historyMemory = &historyLedger{clients: make(map[historyKey]*historyClient)}

func (l *historyLedger) open(sess *Session) *historyReply {
	r := &historyReply{key: historyKey{sess: sess}}
	if sess.multi != nil {
		r.key = historyKey{sess: sess.multi, sid: sess.sid}
	}
	return r
}

// add takes memory for a part of the reply or explains why it is not available.
func (l *historyLedger) add(r *historyReply, size int) error {
	l.lock.Lock()
	if r.closed || atomic.LoadInt32(&r.key.sess.terminating) > 0 {
		l.lock.Unlock()
		return errHistoryBusy
	}
	if r.bytes+size > historyReplyBytes {
		l.lock.Unlock()
		return errHistoryTooLarge
	}
	client := l.clients[r.key]
	held := size
	if client != nil {
		held += client.bytes
	}
	node := historyNodeBytes
	if held <= historySmallBytes {
		node += historySpareBytes
	}
	var stuck *Session
	refused := true
	if held > r.bytes+size && held > historyClientBytes {
		if client.stalled() {
			stuck = r.key.sess
		}
	} else if l.total+size > node {
		stuck = l.slowest()
	} else {
		refused = false
	}
	if refused {
		l.lock.Unlock()
		if stuck != nil {
			stuck.disconnectSlow(slowHistory)
		}
		return errHistoryBusy
	}
	now := time.Now()
	if client == nil {
		client = &historyClient{replies: make(map[*historyReply]struct{}), since: now, last: now}
		l.clients[r.key] = client
	} else if client.bytes <= historySmallBytes && held > historySmallBytes {
		// The time spent on small replies does not count.
		client.since, client.taken = now, 0
	}
	client.replies[r] = struct{}{}
	client.bytes += size
	r.bytes += size
	l.total += size
	l.lock.Unlock()
	return nil
}

// took records that the client has received a part of its replies.
func (c *historyClient) took(size int) {
	c.last = time.Now()
	if c.taken += size; c.taken >= max(historyProgress, c.bytes/historyShare) {
		c.since, c.taken = c.last, 0
	}
}

func (c *historyClient) stalled() bool {
	return c.bytes > historySmallBytes && time.Since(c.since) > historyStall
}

// slowest finds the client to blame for the lack of memory, if there is one.
func (l *historyLedger) slowest() *Session {
	var slow, idle *Session
	var since, last time.Time
	for key, client := range l.clients {
		// The transport between nodes has its own deadline.
		if key.sess.isMultiplex() {
			continue
		}
		if client.stalled() && (slow == nil || client.since.Before(since)) {
			slow, since = key.sess, client.since
		}
		if time.Since(client.last) > historyIdle && (idle == nil || client.last.Before(last)) {
			idle, last = key.sess, client.last
		}
	}
	if slow == nil {
		return idle
	}
	return slow
}

func (l *historyLedger) release(r *historyReply, size int) {
	size = min(size, r.bytes)
	if r.closed || size <= 0 {
		return
	}
	client := l.clients[r.key]
	r.bytes -= size
	client.bytes -= size
	l.total -= size
	if r.bytes == 0 {
		delete(client.replies, r)
		if len(client.replies) == 0 {
			delete(l.clients, r.key)
		}
	}
}

// drop returns all memory of a reply which is not going to be delivered.
func (l *historyLedger) drop(r *historyReply) {
	l.lock.Lock()
	l.release(r, r.bytes)
	l.lock.Unlock()
}

// free returns the memory of messages which have been delivered.
func (l *historyLedger) free(msgs ...*ServerComMessage) {
	l.lock.Lock()
	for _, msg := range msgs {
		if msg.history != nil {
			size := historySize(msg.Data.Head, msg.Data.Content)
			if client := l.clients[msg.history.key]; client != nil && !msg.history.closed {
				client.took(size)
			}
			l.release(msg.history, size)
			msg.history = nil
		}
	}
	l.lock.Unlock()
}

// close returns the memory of all replies queued for a terminated session. The
// session must be marked as terminating, so that nothing is added afterwards.
func (l *historyLedger) close(sess *Session) {
	l.lock.Lock()
	for key, client := range l.clients {
		if key.sess == sess {
			for r := range client.replies {
				r.closed = true
			}
			l.total -= client.bytes
			delete(l.clients, key)
		}
	}
	l.lock.Unlock()
}

func historySize(head map[string]any, content any) int {
	size := historyMessageCost + contentSize(content)
	if len(head) > 0 {
		size += contentSize(head)
	}
	return size
}

// slowReason tells how the server has found out that a client is slow.
type slowReason int

const (
	// Too many messages are waiting.
	slowQueueFull slowReason = iota
	// One message could not be written in time.
	slowWrite
	// Others need the memory, see historyLedger.
	slowHistory
)

var slowReasons = []string{slowQueueFull: "queue_full", slowWrite: "write_timeout", slowHistory: "history_stall"}

// disconnectSlow closes the connection of a client which does not read its
// replies. The rest is cleaned up the same way as when the client disconnects.
// It never blocks, and does nothing if the client is already being disconnected.
func (s *Session) disconnectSlow(reason slowReason) {
	// The client of a multiplexing session is connected to another node.
	if s.isMultiplex() || !s.disconnecting.CompareAndSwap(false, true) {
		return
	}
	s.markEnded(endSlow)
	metrics.slow[reason].Inc()
	statsInc("SlowClientDisconnects", 1)
	logs.Warn.Printf("session: disconnecting a slow client, reason=%s queue=%d sid='%s' uid='%s'",
		slowReasons[reason], len(s.send), s.sid, s.uid)
	switch s.proto {
	case WEBSOCK:
		// Called by topics. Closing a TLS connection may take time.
		go s.ws.Close()
	case GRPC:
		close(s.hangup)
	case LPOLL:
		go func() {
			if globals.sessionStore.remove(s) {
				s.cleanUp(true)
			} else {
				historyMemory.close(s)
			}
		}()
	}
}

// historyRequest is a request for history which has not been completely answered.
type historyRequest struct {
	id, topic string
	at        time.Time
}

type historyRequests struct {
	lock sync.Mutex
	open []historyRequest
}

// begin counts a request. It returns false if the client has to wait.
func (q *historyRequests) begin(id, topic string) bool {
	q.lock.Lock()
	defer q.lock.Unlock()
	now := time.Now()
	q.remove(func(r historyRequest) bool { return now.Sub(r.at) > historyRequestTimeout })
	if len(q.open) >= historyRequestLimit {
		return false
	}
	q.open = append(q.open, historyRequest{id: id, topic: topic, at: now})
	return true
}

func (q *historyRequests) remove(match func(historyRequest) bool) {
	kept := q.open[:0]
	for _, r := range q.open {
		if !match(r) {
			kept = append(kept, r)
		}
	}
	q.open = kept
}

// answered is called for every {ctrl} written to the client.
func (q *historyRequests) answered(ctrl *MsgServerCtrl) {
	if ctrl.Code < http.StatusMultipleChoices {
		// Successful {sub} and other parts of the same request come first.
		if params, ok := ctrl.Params.(map[string]any); !ok || params["what"] != "data" {
			return
		}
	}
	q.lock.Lock()
	defer q.lock.Unlock()
	for i, r := range q.open {
		if r.id == ctrl.Id {
			q.open = append(q.open[:i], q.open[i+1:]...)
			return
		}
	}
}

// detached forgets requests to topics which are not going to answer them.
func (q *historyRequests) detached(topics []string) {
	q.lock.Lock()
	defer q.lock.Unlock()
	for _, topic := range topics {
		q.remove(func(r historyRequest) bool { return r.topic == topic })
	}
}

// beginHistory refuses a request while too many of them are in progress.
func (s *Session) beginHistory(msg *ClientComMessage) bool {
	if s.historyReqs.begin(msg.Id, msg.Original) {
		return true
	}
	metrics.throttled[throttledHistory].Inc()
	logs.Warn.Println("session: too many unfinished history requests", s.sid)
	s.queueOut(ErrServiceUnavailableReply(msg, types.TimeNow()))
	return false
}

// written updates the accounting after a message was written to the client.
func (s *Session) written(msg *ServerComMessage) {
	if s.drain != nil {
		s.drain.answered("", msg)
	}
	msg.acked()
	if msg.history != nil {
		historyMemory.free(msg)
	}
	if msg.Ctrl != nil {
		s.historyReqs.answered(msg.Ctrl)
	}
}

// historyParts is a history reply being received by a proxy topic.
type historyParts struct {
	msgs  []*ServerComMessage
	reply *historyReply
	// There is no memory for it. The confirmation has to be replaced.
	refused bool
}

func (p *historyParts) refuse() {
	historyMemory.drop(p.reply)
	p.msgs, p.refused = nil, true
}
