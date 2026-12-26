package main

import (
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/store/types"
)

func TestPublishRetry(t *testing.T) {
	const id = "aBCd_09-12345678"
	original := types.TimeNow().Add(-time.Hour)
	for _, tc := range []struct {
		name string
		id   any
		code int
	}{
		{"duplicate", id, 202}, {"deleted", id, 202}, {"multiplex", id, 202}, {"proxy", id, 202},
		{"conflict", id, 409}, {"denied", id, 403}, {"failure", id, 500}, {"missing attachment", id, 422}, {"deleted topic", id, 404},
		{"short", "abc", 400}, {"long", strings.Repeat("x", 65), 400}, {"unicode", id + "中", 400}, {"numeric", 123, 400}, {"null", nil, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h TopicTestHelper
			h.setUp(t, 2, types.TopicCatP2P, "p2p-test", true)
			defer h.tearDown()
			previous := globals.usersUpdate
			globals.usersUpdate = make(chan *UserCacheReq, 10)
			defer func() { globals.usersUpdate = previous }()
			uid := h.uids[0]
			h.topic.lastID = 9
			h.topic.announcedID = 9
			if tc.name == "multiplex" || tc.name == "proxy" {
				h.sessions[0].proto = MULTIPLEX
				h.sessions[0].uid = 0
			}
			if tc.code == 403 {
				h.topic.perUser[uid] = perUserData{modeWant: types.ModeRead, modeGiven: types.ModeRead}
			}
			if tc.code != 403 && tc.code != 400 {
				result := types.MessageSaveResult{Duplicate: true, Deleted: tc.name == "deleted", Seq: 4, CreatedAt: original}
				var err error
				if tc.code == 409 {
					err = types.ErrMessageIDConflict
				}
				if tc.code == 422 {
					err = types.ErrAttachmentMissing
				}
				if tc.code == 404 {
					err = types.ErrNotFound
				}
				if tc.code == 500 {
					err = types.ErrInternal
				}
				h.mm.EXPECT().SaveNumbered(gomock.Any(), gomock.Any(), true, gomock.Any()).DoAndReturn(func(m *types.Message, _ []string, _ bool, key types.MessageDedupKey) (types.MessageSaveResult, error) {
					if m.Topic != h.topic.name || m.From != uid.String() || key.ID != id {
						t.Errorf("wrong key %v %v %v", m.Topic, m.From, key.ID)
					}
					return result, err
				})
			}
			msg := &ClientComMessage{Id: "retry-request", Timestamp: types.TimeNow(), AsUser: uid.UserId(), sess: h.sessions[0], Pub: &MsgClientPub{Content: "hello", Head: map[string]any{clientMessageIDHeader: tc.id}}}
			if tc.name == "proxy" {
				msg.sess = &Session{proto: PROXY, uid: uid, multi: h.sessions[0], sid: "remote"}
			}
			h.topic.handleClientMsg(msg)
			h.finish()
			if len(h.results[0].messages) != 1 || len(h.results[1].messages) != 0 || len(h.hubMessages) != 0 || len(globals.usersUpdate) != 0 {
				t.Fatal("expected only a single reply and no fanout or push")
			}
			if h.topic.lastID != 9 || !h.topic.touched.IsZero() || h.topic.perUser[uid].readID != 0 {
				t.Fatal("topic state changed")
			}
			reply := h.results[0].messages[0].(*ServerComMessage)
			if tc.name == "proxy" && reply.sess != msg.sess {
				t.Fatal("reply lost the originating proxy session")
			}
			ctrl := reply.Ctrl
			if ctrl == nil || ctrl.Id != msg.Id || ctrl.Code != tc.code {
				t.Fatalf("unexpected ctrl %+v", ctrl)
			}
			params, _ := ctrl.Params.(map[string]any)
			if tc.code == 202 && (params["seq"] != 4 || params["dup"] != true || (params["deleted"] == true) != (tc.name == "deleted") || !ctrl.Timestamp.Equal(original)) {
				t.Fatalf("bad duplicate %+v", ctrl)
			}
			if (tc.code == 409 || tc.code == 400) && params["what"] != "cmid" {
				t.Fatal(ctrl)
			}
			if tc.code == 422 && params["what"] != "attachment" {
				t.Fatal(ctrl)
			}
			if tc.code == 409 && ctrl.Text != "message id conflict" {
				t.Fatal(ctrl)
			}
		})
	}
}

func TestPublishDatabaseSequence(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatP2P, "p2p-test", true)
	defer h.tearDown()
	h.mm.EXPECT().GetAll(h.topic.name, types.ZeroUid, gomock.Any()).Return(nil, nil)
	h.mm.EXPECT().SaveNumbered(gomock.Any(), gomock.Any(), true, gomock.Any()).DoAndReturn(func(m *types.Message, _ []string, _ bool, _ types.MessageDedupKey) (types.MessageSaveResult, error) {
		m.SeqId = 17
		return types.MessageSaveResult{MarkedRead: true}, nil
	})
	msg := &ClientComMessage{Id: "first", Timestamp: types.TimeNow(), AsUser: h.uids[0].UserId(), Original: h.uids[1].UserId(), sess: h.sessions[0], Pub: &MsgClientPub{NoEcho: true, Content: "hello", Head: map[string]any{clientMessageIDHeader: "retry-1234567890"}}}
	h.topic.handleClientMsg(msg)
	h.finish()
	if h.topic.lastID != 17 || h.topic.perUser[h.uids[0]].readID != 17 {
		t.Fatal("expected database sequence")
	}
	ctrl := h.results[0].messages[0].(*ServerComMessage).Ctrl
	if ctrl.Code != 202 || ctrl.Params.(map[string]any)["seq"] != 17 {
		t.Fatal(ctrl)
	}
	if h.results[1].messages[0].(*ServerComMessage).Data.SeqId != 17 {
		t.Fatal("wrong broadcast sequence")
	}
}

func TestPublishHash(t *testing.T) {
	head := map[string]any{"sender": "usr1", clientMessageIDHeader: "retry-1234567890", "mime": "text/plain"}
	a, err := publishHash(head, map[string]any{"z": 1, "a": 2}, []string{"file"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := publishHash(map[string]any{"mime": "text/plain"}, map[string]any{"a": 2, "z": 1}, []string{"file"})
	if err != nil || a != b {
		t.Fatal("equivalent requests must match")
	}
	c, err := publishHash(head, map[string]any{"a": 2, "z": 1}, nil)
	if err != nil || a == c {
		t.Fatal("attachments must affect hash")
	}
}

func TestPublishRecoverGap(t *testing.T) {
	for _, mode := range []string{"later", "duplicate", "read failure", "pages"} {
		t.Run(mode, func(t *testing.T) {
			var h TopicTestHelper
			h.setUp(t, 3, types.TopicCatGrp, "grpRetry", true)
			defer h.tearDown()
			old := globals.usersUpdate
			globals.usersUpdate = make(chan *UserCacheReq, 10)
			defer func() { globals.usersUpdate = old }()
			stamp := types.TimeNow().Add(-time.Hour)
			makeStored := func(seq int, uid types.Uid) types.Message {
				return types.Message{ObjHeader: types.ObjHeader{CreatedAt: stamp}, From: uid.String(), SeqId: seq, Content: "old"}
			}
			publish := func(i int) {
				h.topic.handleClientMsg(&ClientComMessage{Id: "retry", Timestamp: types.TimeNow(), Original: h.topic.name, RcptTo: h.topic.name, AsUser: h.uids[i].UserId(), sess: h.sessions[i], Pub: &MsgClientPub{Content: "new", Head: map[string]any{clientMessageIDHeader: "retry-123456789" + h.uids[i].String()}}})
			}
			save := func() *gomock.Call { return h.mm.EXPECT().SaveNumbered(gomock.Any(), gomock.Any(), true, gomock.Any()) }
			read := func() *gomock.Call { return h.mm.EXPECT().GetAll(h.topic.name, types.ZeroUid, gomock.Any()) }
			dup := types.MessageSaveResult{Duplicate: true, Seq: 1, CreatedAt: stamp}
			first := makeStored(1, h.uids[0])
			second := makeStored(2, h.uids[1])
			save().Return(types.MessageSaveResult{}, types.ErrInternal)
			publish(0)
			want := []int{1, 2}
			switch mode {
			case "later", "read failure":
				save().DoAndReturn(func(m *types.Message, _ []string, _ bool, _ types.MessageDedupKey) (types.MessageSaveResult, error) {
					m.SeqId = 2
					return types.MessageSaveResult{MarkedRead: true}, nil
				})
				if mode == "read failure" {
					read().Return(nil, types.ErrInternal)
				} else {
					read().Return([]types.Message{first}, nil)
				}
				publish(1)
				if mode == "read failure" {
					if len(globals.usersUpdate) != 0 {
						t.Error("published across failed read")
					}
					read().Return([]types.Message{second, first}, nil)
				}
			case "duplicate":
				want = []int{1}
				read().Return([]types.Message{first}, nil)
			case "pages":
				// The database caps pages below the requested limit and filters tombstones.
				// Sequence 2 was deleted and 3 is a stale invitation.
				call := makeStored(3, h.uids[0])
				call.Head = map[string]any{"webrtc": "started"}
				want = []int{1, 4}
				save().Return(types.MessageSaveResult{Duplicate: true, Seq: 4, CreatedAt: stamp}, nil)
				read().Return([]types.Message{makeStored(4, h.uids[1]), call}, nil)
				read().DoAndReturn(func(_ string, _ types.Uid, q *types.QueryOpt) ([]types.Message, error) {
					if q.Before != 3 || q.Since != 1 {
						t.Errorf("wrong page %+v", q)
					}
					return []types.Message{first}, nil
				})
				publish(1)
			}
			save().Return(dup, nil)
			publish(0)
			h.finish()
			if len(h.results[2].messages) != len(want) || len(globals.usersUpdate) != len(want) {
				t.Fatalf("got %d broadcasts %d pushes, want %v", len(h.results[2].messages), len(globals.usersUpdate), want)
			}
			for i, seq := range want {
				data := h.results[2].messages[i].(*ServerComMessage).Data
				if data.SeqId != seq || (i == 0 && !data.Timestamp.Equal(stamp)) {
					t.Fatalf("unexpected delivery %+v", data)
				}
				push := (<-globals.usersUpdate).PushRcpt
				if push.Payload.SeqId != seq || push.To[types.ParseUserId(data.From)].ShouldIncrementUnreadCountInCache {
					t.Fatalf("bad push %+v", push)
				}
			}
			if h.topic.lastID != want[len(want)-1] {
				t.Fatal(h.topic.lastID)
			}
		})
	}
}

func TestRecoverAcrossDeletedWindow(t *testing.T) {
	var h TopicTestHelper
	h.setUp(t, 2, types.TopicCatGrp, "grpRetry", true)
	defer h.tearDown()
	h.mm.EXPECT().GetAll(h.topic.name, types.ZeroUid, &types.QueryOpt{Since: 1, Before: 101, Limit: 100}).Return(nil, nil)
	h.mm.EXPECT().GetAll(h.topic.name, types.ZeroUid, &types.QueryOpt{Since: 101, Before: 102, Limit: 100}).Return([]types.Message{{SeqId: 101, From: h.uids[0].String(), Content: "still live"}}, nil)
	ok := h.topic.recoverBroadcasts(101)
	h.finish()
	if !ok || h.topic.announcedID != 101 || len(h.results[1].messages) != 1 || h.results[1].messages[0].(*ServerComMessage).Data.SeqId != 101 {
		t.Fatal("failed to advance past deleted window")
	}
}
