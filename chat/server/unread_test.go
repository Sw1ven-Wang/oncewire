package main

import (
	"errors"
	"testing"
	"time"

	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/store/types"
)

func TestReadbackFailureStillBroadcasts(t *testing.T) {
	h := TopicTestHelper{}
	h.setUp(t, 2, types.TopicCatGrp, "grpRead", true)
	defer h.tearDown()
	h.topic.lastID = 100
	uid := h.uids[0]
	h.ss.EXPECT().Update(h.topic.name, uid, map[string]any{"ReadSeqId": 90, "RecvSeqId": 90}).Return(nil)
	h.ss.EXPECT().Get(h.topic.name, uid, false).Return(nil, errors.New("readback unavailable"))
	h.topic.handleNote(&ClientComMessage{AsUser: uid.UserId(), Original: h.topic.name, sess: h.sessions[0], Note: &MsgClientNote{Topic: h.topic.name, What: "read", SeqId: 90}}, true)
	h.finish()
	msgs := h.results[1].messages
	if len(msgs) != 1 || msgs[0].(*ServerComMessage).Info.SeqId != 90 || h.topic.perUser[uid].readID != 90 {
		t.Fatal("missing committed receipt", msgs)
	}
}

func TestPushCountBackpressure(t *testing.T) {
	slots := make(unreadSlots, 1)
	blocked := make(chan struct{})
	delivered := make(chan *push.Receipt, 2)
	send := func(r *push.Receipt) { delivered <- r }
	next := func() *push.Receipt {
		select {
		case r := <-delivered:
			return r
		case <-time.After(time.Second):
			t.Fatal("push dropped")
			return nil
		}
	}
	ids := []types.Uid{1}
	first := &push.Receipt{To: map[types.Uid]push.Recipient{1: {}}}
	second := &push.Receipt{To: map[types.Uid]push.Recipient{1: {}}}
	slots.pushWithUnread(first, ids, func(...types.Uid) (map[types.Uid]int, error) {
		<-blocked
		return map[types.Uid]int{1: 0}, errors.New("timeout")
	}, send)
	slots.pushWithUnread(second, ids, nil, send)
	if got := next(); got != second || got.To[1].Unread != nil {
		t.Fatal("saturated worker delayed push or supplied a badge")
	}
	close(blocked)
	if got := next(); got != first || got.To[1].Unread != nil {
		t.Fatal("error cleared badge")
	}
	make(unreadSlots, 1).pushWithUnread(first, ids, func(...types.Uid) (map[types.Uid]int, error) { return map[types.Uid]int{1: 0}, nil }, send)
	if got := next().To[1].Unread; got == nil || *got != 0 {
		t.Fatal("missing explicit zero")
	}
}
