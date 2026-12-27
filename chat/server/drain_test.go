package main

import (
	"context"
	"testing"
	"time"
)

func TestDrainIndependentWebSockets(t *testing.T) {
	slow := &Session{proto: WEBSOCK, send: make(chan any, 3), drain: newSessionDrain()}
	idle := &Session{proto: WEBSOCK, send: make(chan any, 3), drain: newSessionDrain()}
	if !slow.drain.enter() {
		t.Fatal("initial admission refused")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go slow.drainWS(ctx)
	go idle.drainWS(ctx)
	select {
	case <-idle.send:
		close(idle.drain.written)
	case <-ctx.Done():
		t.Fatal("idle session waited for slow peer")
	}
	// The frame taken before the cut may still be dispatching.
	slow.drain.track("", &ClientComMessage{Id: "pub", Pub: &MsgClientPub{}})
	slow.drain.leave()
	slow.drain.freeze()
	if slow.drain.enter() {
		t.Fatal("accepted frame after cut")
	}
	slow.written(&ServerComMessage{Ctrl: &MsgServerCtrl{Id: "other", Code: 202}})
	select {
	case <-slow.send:
		t.Fatal("shutdown jumped over pending reply")
	case <-time.After(20 * time.Millisecond):
	}
	slow.written(&ServerComMessage{Ctrl: &MsgServerCtrl{Id: "pub", Code: 202}})
	select {
	case v := <-slow.send:
		if _, ok := v.(shutdownFrame); !ok {
			t.Fatalf("unexpected last frame %T", v)
		}
		close(slow.drain.written)
	case <-ctx.Done():
		t.Fatal("session did not drain")
	}
}

func TestDrainRemoteHistoryAndOverlappingIDs(t *testing.T) {
	d := newSessionDrain()
	d.track("a", &ClientComMessage{Id: "1", Sub: &MsgClientSub{Get: &MsgGetQuery{What: "desc data"}}})
	d.track("b", &ClientComMessage{Id: "1", Pub: &MsgClientPub{}})
	done := d.freeze()
	answer := func(sid string, code int, what string) {
		d.answered(sid, &ServerComMessage{Ctrl: &MsgServerCtrl{Id: "1", Code: code, Params: map[string]any{"what": what}}})
	}
	answer("a", 200, "")
	answer("b", 202, "")
	select {
	case <-done:
		t.Fatal("sub reply completed history")
	default:
	}
	answer("a", 208, "data")
	select {
	case <-done:
	default:
		t.Fatal("proxy reply not counted")
	}
}

func TestMasterAdmissionDuringAccessDrain(t *testing.T) {
	c, h := testCluster(t)
	old := globals.lifecycle
	t.Cleanup(func() { globals.lifecycle = old })
	l := &nodeLifecycle{drain: true}
	globals.lifecycle = l
	l.draining.Store(true)
	l.removed.Store(true)
	h.routeCli = make(chan *ClientComMessage, 1)
	req := masterRequest(c, ProxyReqBroadcast, "grpActive")
	req.CliMsg = &ClientComMessage{Id: "x", Pub: &MsgClientPub{}}
	serving(c)
	var rejected bool
	if err := c.TopicMaster(req, &rejected); err != nil || rejected || len(h.routeCli) != 1 {
		t.Fatal("access drain interrupted master", err)
	}
	<-l.master.freeze()
	if err := c.TopicMaster(req, &rejected); err != nil || !rejected {
		t.Fatal("master gate open", err)
	}
	s := (<-h.routeCli).sess.multi
	done := s.drain.freeze()
	select {
	case <-done:
		t.Fatal("lost queued save")
	default:
	}
	s.drain.answered(req.Sess.Sid, &ServerComMessage{Ctrl: &MsgServerCtrl{Id: "x", Code: 202}})
	select {
	case <-done:
	default:
		t.Fatal("forwarding never completed")
	}
}
