package main

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	adapter "github.com/tinode/chat/server/db"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

func TestFinalUserGoneWaitsForInvalidation(t *testing.T) {
	h, hub, _ := p2pForDeletion(t)
	defer h.tearDown()
	h.topic.lastID, h.topic.announcedID = 8, 8
	h.topic.userGone = make(chan *ClusterUserGone, 8)
	h.topic.instance = "old"
	hub.unreg = make(chan *topicUnreg, 1)
	globals.hub = hub
	req := ClusterUserGone{Topic: h.topic.name, User: h.uids[1].UserId()}
	req.Instance, req.Final = "old", true
	result := make(chan error, 1)
	go func() { result <- (&Cluster{}).UserGone(&req, new(bool)) }()
	select {
	case err := <-result:
		t.Fatalf("RPC returned before invalidation: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	h.topic.handleUserGone(<-h.topic.userGone)
	if err := <-result; err != nil || !h.topic.isInactive() {
		t.Fatal("old master still active", err)
	}
	h.finish()
}

func TestChatLateFinalNotification(t *testing.T) {
	h, _, _ := p2pForDeletion(t)
	defer h.tearDown()
	h.topic.instance = "new"
	req := &ClusterUserGone{Topic: h.topic.name, User: h.uids[1].UserId(), Instance: "old", Final: true, handled: make(chan error, 1)}
	h.topic.handleUserGone(req)
	if err := <-req.handled; err != nil || h.topic.isInactive() || h.topic.subsCount() != 2 {
		t.Fatal("late delete invalidated replacement", err)
	}
	h.finish()
}

func TestChatRetiresStaleWriter(t *testing.T) {
	for _, want := range []int{503, 409} {
		h, hub, _ := p2pForDeletion(t)
		h.topic.instance = "old"
		hub.unreg = make(chan *topicUnreg, 1)
		globals.hub = hub
		head := map[string]any{clientMessageIDHeader: "stale-writer-0001"}
		if want == 409 {
			head["x-im-instance"] = "old"
		}
		h.mm.EXPECT().SaveNumbered(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(m *types.Message, _ []string, _ bool, _ types.MessageDedupKey) (types.MessageSaveResult, error) {
			if m.Instance != "old" || m.Head["x-im-instance"] != nil {
				t.Error("instance should only be passed as a write condition")
			}
			return types.MessageSaveResult{}, types.ErrChatInstance
		})
		msg := &ClientComMessage{Id: "test", Timestamp: types.TimeNow(), AsUser: h.uids[0].UserId(), sess: h.sessions[0], Pub: &MsgClientPub{Content: "test", Head: head}}
		h.topic.handleClientMsg(msg)
		h.finish()
		ctrl := h.results[0].messages[0].(*ServerComMessage).Ctrl
		if !h.topic.isInactive() || ctrl.Code != want || want == 409 && ctrl.Params.(map[string]any)["what"] != "instance" {
			t.Errorf("stale writer: %v", ctrl)
		}
		h.tearDown()
	}
}

type chatReviewStore struct {
	adapter.Adapter
	err error
}

func (s chatReviewStore) ChatMembership(string, types.Uid) (string, bool, error) {
	return "current", true, s.err
}

func (s chatReviewStore) DeleteChatSubscription(string, types.Uid, string) (types.ChatDeletion, error) {
	return types.ChatDeletion{Instance: "current"}, s.err
}

func TestChatDuplicateDuringLoad(t *testing.T) {
	h, _, _ := p2pForDeletion(t)
	defer h.tearDown()
	defer store.SetTestAdapter(store.Store.GetAdapter())
	store.SetTestAdapter(chatReviewStore{})
	h.topic.instance = "current"
	h.sessions[0].addSub(h.topic.name, &Subscription{instance: h.topic.instance})
	h.topic.registerSession(&ClientComMessage{Id: "2", Sub: &MsgClientSub{Instance: "current"},
		Original: h.uids[1].UserId(), AsUser: h.uids[0].UserId(), sess: h.sessions[0]})
	h.finish()
	ctrl := h.results[0].messages[0].(*ServerComMessage).Ctrl
	params, _ := ctrl.Params.(map[string]any)
	if ctrl.Code != 304 || params["instance"] != "current" {
		t.Errorf("duplicate returned %d with instance %v", ctrl.Code, params["instance"])
	}
}

func TestChatOfflineDeleteResult(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code int
	}{{nil, 200}, {types.ErrChatInstance, 503}} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			c, _ := testCluster(t)
			c.rehash([]string{"b"})
			c.fo = nil // The master is unreachable, but this server can still commit.
			h, hub, _ := p2pForDeletion(t)
			defer h.tearDown()
			defer h.finish()
			defer store.SetTestAdapter(store.Store.GetAdapter())
			store.SetTestAdapter(chatReviewStore{err: tc.err})
			hub.topicDel(h.topic.name, h.topic)
			s := test_makeSession(h.uids[0])
			h.tt.EXPECT().GetSubs(h.topic.name, gomock.Any()).Return([]types.Subscription{
				{User: h.uids[0].String(), Instance: "current"}, {User: h.uids[1].String(), Instance: "current"},
			}, nil)
			hub.topicUnreg(s, h.topic.name, &ClientComMessage{Id: "1", Del: &MsgClientDel{What: "topic"},
				Original: h.uids[1].UserId(), AsUser: s.uid.UserId(), sess: s}, StopDeleted)
			select {
			case m := <-s.send:
				if got := m.(*ServerComMessage).Ctrl.Code; got != tc.code {
					t.Errorf("got %d, want %d", got, tc.code)
				}
			case <-time.After(time.Second):
				t.Error("delete not acknowledged")
			}
		})
	}
}

type busyChatMaster struct{ calls chan string }

func (p *busyChatMaster) UserGone(req *ClusterUserGone, _ *bool) error {
	p.calls <- req.Instance
	return errors.New("busy")
}

func TestChatUserGoneRetries(t *testing.T) {
	c, _ := testCluster(t)
	c.rehash([]string{"b"})
	peer := &busyChatMaster{calls: make(chan string, 8)}
	c.nodes["b"] = peerNode(t, peer)
	done := make(chan error, 4)
	c.userGone("p2pDelete", 1, types.ChatDeletion{Instance: "current"}, func(err error) { done <- err })
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("no completion callback")
	}
	for range 3 {
		select {
		case instance := <-peer.calls:
			if instance != "current" {
				t.Fatal("retry lost instance")
			}
		case <-time.After(time.Second):
			t.Fatal("missing retry")
		}
	}
	select {
	case <-done:
		t.Error("completion callback repeated")
	case <-peer.calls:
		t.Error("too many retries")
	case <-time.After(600 * time.Millisecond):
	}
}

func TestFailedFirstJoinStartsIdleTimer(t *testing.T) {
	for _, cause := range []string{"membership", "partition", "sys"} {
		t.Run(cause, func(t *testing.T) {
			if cause != "membership" {
				testCluster(t)
			}
			h, _, _ := p2pForDeletion(t)
			defer h.tearDown()
			defer store.SetTestAdapter(store.Store.GetAdapter())
			store.SetTestAdapter(chatReviewStore{err: errors.New("db timeout")})
			h.topic.instance = "current"
			if cause == "sys" {
				h.topic.cat = types.TopicCatSys
			}
			clear(h.topic.sessions)
			h.sessions[0].delSub(h.topic.name)
			h.topic.killTimer.Stop()
			h.topic.registerSession(&ClientComMessage{Id: "join", Sub: &MsgClientSub{}, Original: h.uids[1].UserId(),
				AsUser: h.uids[0].UserId(), sess: h.sessions[0]})
			active := h.topic.killTimer.Stop()
			h.finish()
			if ctrl := h.results[0].messages[0].(*ServerComMessage).Ctrl; ctrl.Code < 500 || len(h.topic.sessions) != 0 {
				t.Fatalf("expected refused join, got %d", ctrl.Code)
			}
			if active != (cause != "sys") {
				t.Fatalf("idle timer active=%v", active)
			}
		})
	}
}

func TestChatJoinRetiresStaleMaster(t *testing.T) {
	h, hub, _ := p2pForDeletion(t)
	defer h.tearDown()
	defer store.SetTestAdapter(store.Store.GetAdapter())
	store.SetTestAdapter(chatReviewStore{})
	h.topic.instance = "old"
	hub.unreg = make(chan *topicUnreg, 1)
	globals.hub = hub
	accepted := h.topic.checkChatJoin(&ClientComMessage{Id: "join", Sub: &MsgClientSub{Instance: "current"},
		Original: h.uids[1].UserId(), AsUser: h.uids[0].UserId(), sess: h.sessions[0]})
	h.finish()
	if accepted || !h.topic.isInactive() || len(hub.unreg) != 1 || (<-hub.unreg).expected != h.topic {
		t.Fatal("join did not retire the old master")
	}
}
