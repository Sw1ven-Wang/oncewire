package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/store/types"
)

func batchPub(s *Session, n int) *ClientComMessage {
	id := fmt.Sprintf("batch-message-%04d", n)
	return &ClientComMessage{Id: fmt.Sprint(n), Original: "grpBatch", RcptTo: "grpBatch", AsUser: s.uid.UserId(), Timestamp: types.TimeNow(), sess: s, Pub: &MsgClientPub{Topic: "grpBatch", Content: "text", Head: map[string]any{clientMessageIDHeader: id}}}
}

func TestBatchEligibility(t *testing.T) {
	s := test_makeSession(1)
	topic := &Topic{name: "grpBatch", cat: types.TopicCatGrp}
	if batchBytes(topic, batchPub(s, 1)) == 0 {
		t.Fatal("plain text excluded")
	}
	for _, edit := range []func(*ClientComMessage){
		func(m *ClientComMessage) { m.Pub.Content = map[string]any{"txt": "text"} },
		func(m *ClientComMessage) { m.Pub.Head = nil },
		func(m *ClientComMessage) { m.Pub.Head[clientMessageIDHeader] = "short" },
		func(m *ClientComMessage) { m.Pub.Head["replace"] = ":41" },
		func(m *ClientComMessage) { m.Pub.Head["webrtc"] = "started" },
		func(m *ClientComMessage) { m.Pub.Head["mime"] = "text/x-drafty" },
		func(m *ClientComMessage) { m.Pub.Head["other"] = true },
		func(m *ClientComMessage) { m.Pub.Head["sender"] = "usr" },
		func(m *ClientComMessage) { m.Extra = &MsgClientExtra{Attachments: []string{"f"}} },
		func(m *ClientComMessage) { m.AsUser = types.Uid(2).UserId() },
		func(m *ClientComMessage) { m.Pub = nil; m.Note = &MsgClientNote{} },
		func(m *ClientComMessage) { m.Pub.Content = strings.Repeat("中", 23000) },
	} {
		m := batchPub(s, 1)
		edit(m)
		if batchBytes(topic, m) != 0 {
			t.Fatal("unsafe message admitted")
		}
	}
	topic.isChan = true
	if batchBytes(topic, batchPub(s, 1)) != 0 {
		t.Fatal("channel")
	}
	for _, cat := range []types.TopicCat{types.TopicCatP2P, types.TopicCatSys, types.TopicCatMe} {
		topic.isChan = false
		topic.cat = cat
		if batchBytes(topic, batchPub(s, 1)) != 0 {
			t.Fatal(cat)
		}
	}
}

func TestBatchReplyOrder(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpBatch", false)
	defer h.tearDown()
	limited(t, nil, newOverloadGuard(2, 0))
	topic := h.topic
	topic.lastID, topic.announcedID = 40, 40
	topic.clientMsg = make(chan *ClientComMessage, 16)
	s, denied := test_makeSession(1), test_makeSession(2)
	s.sid = "writer"
	s.send = make(chan any, 32)
	topic.sessions[s] = perSessionData{uid: 1}
	topic.perUser[2] = perUserData{modeGiven: types.ModeRead, modeWant: types.ModeRead}
	topic.clientMsg <- batchPub(s, 1)
	topic.clientMsg <- batchPub(denied, 3)
	topic.clientMsg <- batchPub(s, 2)
	writer := batchWriter{size: 16, save: func(items []types.MessageWrite) {
		if len(s.send) != 0 || len(denied.send) != 0 || len(items) != 3 || globals.overload.inflight != 1 {
			t.Fatal("early reply or wrong admission", len(items))
		}
		for i, n := range []int{41, 41, 42} {
			items[i].Message.SeqId = n
			items[i].Result = types.MessageSaveResult{Seq: n, Duplicate: i == 1, MarkedRead: i != 1}
		}
	}}
	topic.handleQueuedClient(batchPub(s, 1), writer)
	h.finish()
	var seen []string
	for len(s.send) > 0 {
		m := (<-s.send).(*ServerComMessage)
		if m.Data != nil {
			seen = append(seen, fmt.Sprint("data", m.Data.SeqId))
		} else if m.Ctrl != nil {
			p := m.Ctrl.Params.(map[string]any)
			seen = append(seen, fmt.Sprintf("ack%v:%v", p["seq"], p["dup"] == true))
		}
	}
	if !slices.Equal(seen, []string{"ack41:false", "data41", "ack41:true", "ack42:false", "data42"}) {
		t.Fatal(seen)
	}
	if len(denied.send) != 1 || (<-denied.send).(*ServerComMessage).Ctrl.Code != 403 || topic.lastID != 42 || topic.announcedID != 42 || topic.perUser[1].readID != 42 || globals.overload.inflight != 0 {
		t.Fatal("incorrect final state")
	}
}

func TestBatchBoundaries(t *testing.T) {
	for _, kind := range []string{"limit", "bytes", "edit", "note", "legacy", "meta", "join", "leave", "account", "gone", "exit", "delete-user"} {
		t.Run(kind, func(t *testing.T) {
			var h TopicTestHelper
			h.setUp(t, 2, types.TopicCatGrp, "grpBatch", true)
			defer h.tearDown()
			topic, s := h.topic, h.sessions[0]
			topic.clientMsg = make(chan *ClientComMessage, 16)
			first, second, boundary := batchPub(s, 1), batchPub(s, 2), batchPub(s, 3)
			count, batch, singles := 1, 2, 1
			limit := 16
			switch kind {
			case "limit":
				limit = 2
				count = 2
				singles = 0
			case "bytes":
				first.Pub.Content = strings.Repeat("x", 32000)
				boundary.Pub.Content = strings.Repeat("x", 34000)
			case "edit":
				boundary.Pub.Head["replace"] = ":1"
			case "note":
				boundary.Pub = nil
				boundary.Note = &MsgClientNote{What: "kp"}
				singles = 0
			case "legacy":
				boundary.Pub.Head = nil
			default:
				count, batch = 3, 0
				switch kind {
				case "meta":
					topic.meta = make(chan *ClientComMessage, 1)
					topic.meta <- &ClientComMessage{Set: &MsgClientSet{}}
				case "join":
					topic.reg = make(chan *ClientComMessage, 1)
					topic.reg <- &ClientComMessage{}
				case "leave":
					topic.unreg = make(chan *ClientComMessage, 1)
					topic.unreg <- &ClientComMessage{}
				case "account":
					topic.userStatus = make(chan *userStatusReq, 1)
					topic.userStatus <- &userStatusReq{}
				case "gone":
					topic.userGone = make(chan *ClusterUserGone, 1)
					topic.userGone <- &ClusterUserGone{}
				case "exit":
					topic.exit = make(chan *shutDown, 1)
					topic.exit <- &shutDown{}
				case "delete-user":
					topic.userDelete = make(chan *userDeleteReq, 1)
					topic.userDelete <- &userDeleteReq{}
				}
			}
			topic.clientMsg <- second
			topic.clientMsg <- boundary
			topic.clientMsg <- batchPub(s, 4)
			called := false
			writer := batchWriter{size: limit, save: func(rows []types.MessageWrite) {
				called = true
				if len(rows) != batch {
					t.Fatal("wrong transaction length", len(rows), batch)
				}
				for i := range rows {
					rows[i].Message.SeqId = i + 1
					rows[i].Result.Seq = i + 1
				}
			}}
			if singles == 1 {
				if kind == "legacy" {
					h.mm.EXPECT().Save(gomock.Any(), gomock.Nil(), true).Return(nil, false)
				} else {
					h.mm.EXPECT().SaveNumbered(gomock.Any(), gomock.Nil(), true, gomock.Any()).DoAndReturn(func(m *types.Message, _ []string, _ bool, key types.MessageDedupKey) (types.MessageSaveResult, error) {
						if key.ID != fmt.Sprintf("batch-message-%04d", batch+1) || batch > 0 && !called {
							t.Error("boundary out of order")
						}
						return types.MessageSaveResult{}, nil
					})
				}
			}
			req := topic.handleQueuedClient(first, writer)
			h.finish()
			if called != (batch != 0) || len(topic.clientMsg) != count || (req != nil) != (kind == "delete-user") {
				t.Fatal(kind, called, len(topic.clientMsg))
			}
			if count == 1 && (<-topic.clientMsg).Id != "4" {
				t.Fatal("boundary put back behind a later message")
			}
		})
	}
}

func TestBatchOverload(t *testing.T) {
	g := newOverloadGuard(24, 500*time.Millisecond)
	now := g.epoch
	for range 20 {
		g.beginBatch(now, 16)
	}
	if g.inflight != 20 {
		t.Fatal("counted rows instead of transactions")
	}
	for i := 1; i <= 2; i++ {
		g.step(now.Add(time.Duration(i) * 10 * time.Millisecond))
	}
	for range 20 {
		g.endBatch(now, now.Add(25*time.Millisecond), 16)
	}
	if g.level.Load() != 0 || g.inflight != 0 {
		t.Fatal("false overload")
	}
	for range overloadWindow {
		g.step(now)
	}
	g.beginBatch(now, 16)
	for i := 1; i < 7; i++ {
		g.step(now.Add(time.Duration(i) * overloadTick))
	}
	g.random = func() float64 { return 0 }
	if g.admitPub() == 0 {
		t.Fatal("one stalled batch of 16 bypassed the five-message threshold")
	}
	g.endBatch(now, now.Add(3*time.Second), 16)
	for i := 7; i < 50; i++ {
		g.step(now.Add(time.Duration(i) * overloadTick))
	}
	if g.level.Load() != 0 || g.inflight != 0 || g.started != 0 {
		t.Fatal("failed to recover")
	}
}

func TestBatchGapFailure(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpBatch", false)
	defer h.tearDown()
	s := test_makeSession(1)
	s.send = make(chan any, 32)
	group := make([]*ClientComMessage, 16)
	for i := range group {
		group[i] = batchPub(s, i)
	}
	// An earlier acknowledgement was lost. If the database goes away
	// after this commit, don't wait for the same failed read 16 times.
	h.mm.EXPECT().GetAll(h.topic.name, types.ZeroUid, gomock.Any()).Return(nil, types.ErrInternal).Times(1)
	h.topic.saveGroup(group, batchWriter{size: 16, save: func(items []types.MessageWrite) {
		for i := range items {
			items[i].Message.SeqId = i + 2
			items[i].Result.Seq = i + 2
		}
	}})
	h.finish()
	if len(s.send) != 16 || h.topic.lastID != 17 || h.topic.announcedID != 0 {
		t.Fatal("lost acknowledgements or broadcast across a gap")
	}
	for i := range group {
		ctrl := (<-s.send).(*ServerComMessage).Ctrl
		if ctrl.Code != 202 || ctrl.Params.(map[string]any)["seq"] != i+2 {
			t.Fatal("unexpected reply")
		}
	}
}

func TestBatchOverloadAdmission(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpBatch", false)
	defer h.tearDown()
	g := newOverloadGuard(24, 500*time.Millisecond)
	limited(t, nil, g)
	g.level.Store(1000)
	random := []float64{1, 0, 0, 1}
	g.random = func() float64 {
		n := random[0]
		random = random[1:]
		return n
	}
	s := test_makeSession(1)
	s.send = make(chan any, 8)
	h.topic.saveGroup([]*ClientComMessage{batchPub(s, 1), batchPub(s, 2), batchPub(s, 3)}, batchWriter{size: 16, save: func(items []types.MessageWrite) {
		if len(s.send) != 0 || len(items) != 2 || items[1].Key.ID != "batch-message-0003" || g.inflight != 1 || g.messages != 2 {
			t.Fatal("not admitted individually")
		}
		for i := range items {
			items[i].Message.SeqId = i + 1
			items[i].Result.Seq = i + 1
		}
	}})
	h.finish()
	if len(s.send) != 3 || len(random) != 0 {
		t.Fatal("wrong number of replies")
	}
	for _, code := range []int{202, 503, 202} {
		if (<-s.send).(*ServerComMessage).Ctrl.Code != code {
			t.Fatal("wrong reply order")
		}
	}
}
