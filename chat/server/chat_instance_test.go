package main

import (
	"testing"
	"time"

	"github.com/golang/mock/gomock"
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
