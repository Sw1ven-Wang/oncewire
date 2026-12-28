package main

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/tinode/chat/server/logs"
)

// The same request ID may be in use on several sessions behind one proxy.
type drainKey struct{ sid, id string }
type pendingReply struct {
	history bool
	at      time.Time
	count   int
}

// Track the gap between accepting a frame and writing its reply. A database
// counter alone misses queued requests, proxy hops and unwritten confirmations.
type drainQueue struct {
	mu          sync.Mutex
	dispatching int
	replies     map[drainKey]pendingReply
	frozen      chan struct{}
	overflow    time.Time
}

func (q *drainQueue) enter() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.frozen != nil {
		return false
	}
	q.dispatching++
	return true
}

func (q *drainQueue) leave() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dispatching--
	q.signal()
}

func (q *drainQueue) signal() {
	if q.frozen != nil && q.dispatching == 0 && len(q.replies) == 0 && time.Now().After(q.overflow) {
		select {
		case <-q.frozen:
		default:
			close(q.frozen)
		}
	}
}

func (q *drainQueue) freeze() <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.frozen == nil {
		q.frozen = make(chan struct{})
	}
	q.prune(time.Now())
	q.signal()
	return q.frozen
}

// A peer may disappear without a reply. Bound both memory and the age
// of lost requests. At capacity wait the full drain deadline.
func (q *drainQueue) prune(now time.Time) {
	for key, r := range q.replies {
		if now.Sub(r.at) > time.Minute {
			delete(q.replies, key)
		}
	}
}

func (q *drainQueue) track(sid string, msg *ClientComMessage) {
	if msg == nil || msg.Id == "" {
		return
	}
	history := msg.Get != nil && parseMsgClientMeta(msg.Get.What)&constMsgMetaData != 0 ||
		msg.Sub != nil && msg.Sub.Get != nil && parseMsgClientMeta(msg.Sub.Get.What)&constMsgMetaData != 0
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	if q.replies == nil {
		q.replies = make(map[drainKey]pendingReply)
	}
	if len(q.replies) >= 1024 {
		if now.After(q.overflow) {
			q.prune(now)
		}
		if len(q.replies) >= 1024 {
			q.overflow = now.Add(time.Minute)
			return
		}
	}
	key := drainKey{sid, msg.Id}
	r := q.replies[key]
	q.replies[key] = pendingReply{history, now, r.count + 1}
}

func (q *drainQueue) answered(sid string, msg *ServerComMessage) {
	if msg == nil {
		return
	}
	var id string
	var end bool
	if ctrl := msg.Ctrl; ctrl != nil {
		id = ctrl.Id
		params, _ := ctrl.Params.(map[string]any)
		end = ctrl.Code >= 300 || params["what"] == "data"
	} else if msg.Meta != nil {
		id = msg.Meta.Id
	}
	if id != "" {
		q.complete(drainKey{sid, id}, end)
	}
}

func (q *drainQueue) complete(k drainKey, end bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	r, ok := q.replies[k]
	if !ok || r.history && !end {
		return
	}
	if r.count > 1 {
		r.count--
		q.replies[k] = r
	} else {
		delete(q.replies, k)
	}
	q.signal()
}

type sessionDrain struct {
	drainQueue
	written chan struct{}
}

func newSessionDrain() *sessionDrain { return &sessionDrain{written: make(chan struct{})} }

// Only the socket writer may send 205. Queue it behind the last reply.
type shutdownFrame struct{}

func (s *Session) drainWS(ctx context.Context) {
	d := s.drain
	s.markEnded(endShutdown)
	select {
	case <-d.freeze():
		select {
		case s.send <- shutdownFrame{}:
			select {
			case <-d.written:
				return
			case <-ctx.Done():
			}
		case <-d.written:
			return
		case <-ctx.Done():
		}
	case <-d.written:
		return
	case <-ctx.Done():
	}
	s.closeWS()
	logs.Warn.Println("drain: websocket deadline")
}

func (ss *SessionStore) drainingSessions(protocol SessionProto) []*Session {
	var out []*Session
	ss.Range(func(_ string, s *Session) bool {
		if s.drain != nil && s.proto == protocol {
			out = append(out, s)
		}
		return true
	})
	return out
}

// The last slot is at most 1.5s after the first. A lone user does not wait
// for a timer, and a slow socket or file transfer never holds another one.
func (l *nodeLifecycle) drainAccess(server *http.Server, ss *SessionStore) {
	l.draining.Store(true)
	close(l.stopUpgrades)
	logs.Info.Println("drain: access")
	time.Sleep(2 * time.Second)
	l.removed.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 28*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := server.Shutdown(ctx); err != nil {
			logs.Warn.Println("drain: HTTP deadline")
			server.Close()
		}
	})
	clients := ss.drainingSessions(WEBSOCK)
	gap := min(75*time.Millisecond, 1500*time.Millisecond/time.Duration(max(1, len(clients)-1)))
	for i, s := range clients {
		wg.Go(func() {
			time.Sleep(time.Duration(i) * gap)
			limit, stop := context.WithTimeout(ctx, 10*time.Second)
			defer stop()
			s.drainWS(limit)
		})
	}
	wg.Wait()
}

// Keep serving remote users for the entire access drain. Gate new master
// calls first, then wait for already admitted work to reach the proxy FIFO.
// If topic shutdown itself is stuck, do not keep confirming ownership.
func (l *nodeLifecycle) drainMaster(ss *SessionStore) *time.Timer {
	logs.Info.Println("drain: master")
	watchdog := time.AfterFunc(3*time.Second, func() { stopNode("drain: master shutdown deadline") })
	ctx, cancel := context.WithTimeout(context.Background(), 2200*time.Millisecond)
	defer cancel()
	select {
	case <-l.master.freeze():
	case <-ctx.Done():
		logs.Warn.Println("drain: master RPC deadline")
		return watchdog
	}
	for _, s := range ss.drainingSessions(MULTIPLEX) {
		select {
		case <-s.drain.freeze():
		case <-s.drain.written:
		case <-ctx.Done():
			logs.Warn.Println("drain: proxy reply deadline")
			return watchdog
		}
	}
	return watchdog
}
