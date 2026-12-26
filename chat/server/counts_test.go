package main

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/store/types"
)

// countsFixture is a topic with one client. Counting takes until release is called.
type countsFixture struct {
	TopicTestHelper
	client  *Session
	asked   chan string
	release func(map[string]types.TopicCounts)
}

func newCountsFixture(t *testing.T, cat types.TopicCat, name string) *countsFixture {
	f := &countsFixture{asked: make(chan string, 4)}
	f.setUp(t, 1, cat, name, false)
	f.tt.EXPECT().UpdateSubCnt(gomock.Any()).Return(nil).AnyTimes()
	f.uu.EXPECT().UpdateLastSeen(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	f.client = &Session{proto: WEBSOCK, sid: "client", uid: f.uids[0], subs: map[string]*Subscription{},
		send: make(chan any, 8), detach: make(chan string, 2)}
	f.topic.sessions[f.client] = perSessionData{uid: f.uids[0]}
	f.topic.exit = make(chan *shutDown, 1)
	f.topic.unreg = make(chan *ClientComMessage)
	f.topic.meta = make(chan *ClientComMessage)
	f.topic.serverMsg = make(chan *ServerComMessage)

	results := make(chan map[string]types.TopicCounts, 4)
	f.release = func(counts map[string]types.TopicCounts) { results <- counts }
	saved := unreadStore
	unreadStore.enabled = func() bool { return true }
	unreadStore.byTopic = func(_ types.Uid, topic string) map[string]types.TopicCounts {
		f.asked <- topic
		return <-results
	}
	go f.topic.runLocal(f.hub)
	t.Cleanup(func() {
		close(results)
		f.topic.exit <- &shutDown{reason: StopShutdown}
		<-f.topic.done
		eventually(t, "counting does not end", func() bool { return len(metaCounts) == 0 })
		unreadStore = saved
		f.finish()
		f.tearDown()
	})
	return f
}

func (f *countsFixture) get(original, what string, bits int) {
	f.topic.meta <- &ClientComMessage{Id: "7", Original: original, RcptTo: f.topic.name, AsUser: f.uids[0].UserId(),
		MetaWhat: bits, Get: &MsgClientGet{Topic: original, MsgGetQuery: MsgGetQuery{What: what}}, sess: f.client}
}

func (f *countsFixture) next(t *testing.T, what string) *MsgServerMeta {
	t.Helper()
	for timeout := time.After(time.Second); ; {
		select {
		case msg := <-f.client.send:
			if meta := msg.(*ServerComMessage).Meta; meta != nil {
				return meta
			}
			if msg.(*ServerComMessage).Pres == nil {
				t.Fatal("unexpected message instead of ", what, ": ", msg.(*ServerComMessage).describe())
			}
		case <-timeout:
			t.Fatal("missing: ", what)
		}
	}
}

func (f *countsFixture) silent(t *testing.T, why string) {
	t.Helper()
	select {
	case msg := <-f.client.send:
		body, _ := json.Marshal(msg)
		t.Fatalf("%s: %s", why, body)
	case <-time.After(100 * time.Millisecond):
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestDescDoesNotWaitForCounts(t *testing.T) {
	f := newCountsFixture(t, types.TopicCatGrp, "grpCounts")
	f.get("grpCounts", "desc", constMsgMetaDesc)
	first := f.next(t, "description before the count")
	if first.Id != "7" || first.Desc.Acs == nil || first.Desc.Unread != nil {
		t.Fatal(asJSON(t, first))
	}
	<-f.asked
	f.release(map[string]types.TopicCounts{"grpCounts": {SeqId: 7, ReadSeqId: 5, Unread: 0}})
	second := f.next(t, "count")
	if got := asJSON(t, second.Desc); second.Id != "" || second.Topic != "grpCounts" || got != `{"seq":7,"read":5,"unread":0}` {
		t.Fatal(second.Id, second.Topic, got)
	}

	// The count has failed or took too long.
	f.get("grpCounts", "desc", constMsgMetaDesc)
	f.next(t, "description")
	f.release(nil)
	f.silent(t, "failed count was sent")
}

func TestCountsAfterLeaving(t *testing.T) {
	f := newCountsFixture(t, types.TopicCatGrp, "grpCounts")
	f.get("grpCounts", "desc", constMsgMetaDesc)
	f.next(t, "description")
	f.topic.unreg <- &ClientComMessage{sess: f.client}
	f.release(map[string]types.TopicCounts{"grpCounts": {SeqId: 7, Unread: 7}})
	f.silent(t, "the session has left")
}

func TestCountsAfterRevocation(t *testing.T) {
	f := newCountsFixture(t, types.TopicCatGrp, "grpCounts")
	uid := f.uids[0].UserId()
	f.ss.EXPECT().Update("grpCounts", f.uids[0], gomock.Any()).Return(nil)
	f.get("grpCounts", "desc", constMsgMetaDesc)
	f.next(t, "description")
	// The owner gives up reading: the session remains attached.
	f.topic.meta <- &ClientComMessage{Id: "8", Original: "grpCounts", RcptTo: "grpCounts", AsUser: uid, MetaWhat: constMsgMetaSub, sess: f.client,
		Set: &MsgClientSet{Topic: "grpCounts", MsgSetQuery: MsgSetQuery{Sub: &MsgSetSub{Mode: "JWPASDO"}}}}
	eventually(t, "permission not changed", func() bool {
		select {
		case msg := <-f.client.send:
			ctrl := msg.(*ServerComMessage).Ctrl
			if ctrl != nil && ctrl.Code >= 300 {
				t.Fatal(ctrl)
			}
			return ctrl != nil && ctrl.Id == "8"
		default:
			return false
		}
	})
	for len(f.client.send) > 0 {
		<-f.client.send
	}
	f.release(map[string]types.TopicCounts{"grpCounts": {SeqId: 7, Unread: 7}})
	f.silent(t, "no permission to read")
}

func contact(topic, with string, seq, read int) types.Subscription {
	sub := types.Subscription{Topic: topic, ModeWant: types.ModeCFull, ModeGiven: types.ModeCFull, ReadSeqId: read}
	sub.SetSeqId(seq)
	sub.SetWith(with)
	return sub
}

func TestContactsDoNotWaitForCounts(t *testing.T) {
	f := newCountsFixture(t, types.TopicCatMe, types.Uid(1).UserId())
	other := types.Uid(2).UserId()
	p2p := types.Uid(1).P2PName(2)
	f.topic.perSubs = map[string]perSubsData{other: {online: true, enabled: true}}
	f.uu.EXPECT().GetTopics(f.uids[0], gomock.Any()).Return([]types.Subscription{contact("grpA", "", 9, 3), contact(p2p, other, 4, 4),
		contact("grpGone", "", 5, 1), contact("grpHidden", "", 5, 1), contact("grpLost", "", 5, 1)}, nil)
	f.get("me", "sub", constMsgMetaSub)
	first := f.next(t, "contacts before the counts")
	if len(first.Sub) != 5 || strings.Contains(asJSON(t, first), "unread") {
		t.Fatal(asJSON(t, first))
	}
	<-f.asked
	// These arrive while the messages are being counted.
	f.topic.serverMsg <- &ServerComMessage{Pres: &MsgServerPres{Topic: "me", Src: "grpGone", What: "gone"}}
	f.topic.serverMsg <- &ServerComMessage{Pres: &MsgServerPres{Topic: "me", Src: "grpHidden", What: "acs", Acs: &MsgAccessMode{Want: "-R"}}}
	// A change of someone else's permissions.
	f.topic.serverMsg <- &ServerComMessage{Pres: &MsgServerPres{Topic: "me", Src: "grpA", What: "acs", AcsTarget: other}}
	// The queue is not buffered: the above have been processed when this one is accepted.
	f.topic.serverMsg <- &ServerComMessage{Pres: &MsgServerPres{Topic: "me", Src: "grpA", What: "ua"}}
	f.release(map[string]types.TopicCounts{"grpA": {SeqId: 10, ReadSeqId: 3, Unread: 6}, p2p: {SeqId: 4, ReadSeqId: 4},
		"grpGone": {SeqId: 5, Unread: 5}, "grpHidden": {SeqId: 5, Unread: 5}})
	second := f.next(t, "counts")
	want := `[{"read":3,"unread":6,"topic":"grpA","seq":10},{"online":true,"read":4,"unread":0,"topic":"` + other + `","seq":4}]`
	if got := asJSON(t, second.Sub); second.Id != "" || second.Topic != "me" || got != want {
		t.Fatal(second.Id, second.Topic, "\n", got, "\n", want)
	}
}

func TestProxyDropsLateCounts(t *testing.T) {
	testCluster(t)
	client := &Session{proto: WEBSOCK, sid: "client", send: make(chan any, 8)}
	globals.sessionStore.sessCache["client"] = client
	proxy := &Topic{name: "grpTest", isProxy: true, sessions: map[*Session]perSessionData{}}
	timer := time.NewTimer(time.Hour)
	respond := func(desc *MsgTopicDesc) {
		// Same as when sent by another node.
		var wire bytes.Buffer
		in := ClusterResp{OrigSid: "client", OrigReqType: ProxyReqJoin, SrvMsg: &ServerComMessage{Meta: &MsgServerMeta{Topic: "grpTest", Desc: desc}}}
		var out ClusterResp
		if err := gob.NewEncoder(&wire).Encode(&in); err != nil {
			t.Fatal(err)
		}
		if err := gob.NewDecoder(&wire).Decode(&out); err != nil {
			t.Fatal(err)
		}
		proxy.proxyMasterResponse(&out, timer)
	}
	counts := &MsgTopicDesc{SeqId: 3, Unread: 0}
	respond(counts)
	if len(client.send) != 0 {
		t.Fatal("counts sent to a session which has left")
	}
	// Other replies do not require a subscription.
	respond(&MsgTopicDesc{SeqId: 3})
	proxy.sessions[client] = perSessionData{}
	respond(counts)
	if len(client.send) != 2 {
		t.Fatal("reply lost", len(client.send))
	}
	// There is no field for the count.
	client.proto = GRPC
	respond(counts)
	if len(client.send) != 2 {
		t.Fatal("counts without a count")
	}
}

// Only counts come without the access mode: clients tell them apart by that.
func TestAccessModeInContacts(t *testing.T) {
	full := contact("grpA", "", 9, 3)
	f := newCountsFixture(t, types.TopicCatGrp, "grpCounts")
	full.User = types.Uid(2).String()
	f.topic.perUser[1] = perUserData{modeWant: types.ModeCReadOnly, modeGiven: types.ModeCReadOnly}
	full.ModeGiven, full.ModeWant = types.ModeCReadOnly, types.ModeCReadOnly
	f.tt.EXPECT().GetUsers("grpCounts", gomock.Any()).Return([]types.Subscription{full}, nil)
	f.get("grpCounts", "sub", constMsgMetaSub)
	meta := f.next(t, "subscribers")
	if got := asJSON(t, meta.Sub); !strings.Contains(got, `"acs":{}`) {
		t.Fatal(got)
	}
	var wire bytes.Buffer
	var out MsgServerMeta
	if err := gob.NewEncoder(&wire).Encode(meta); err != nil {
		t.Fatal(err)
	}
	if err := gob.NewDecoder(&wire).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if got := asJSON(t, out.Sub); !strings.Contains(got, `"acs":{}`) {
		t.Fatal("lost between the nodes", got)
	}
}

func pushTo(uids ...types.Uid) (*push.Receipt, []types.Uid) {
	r := &push.Receipt{To: map[types.Uid]push.Recipient{}}
	for _, uid := range uids {
		r.To[uid] = push.Recipient{}
	}
	return r, uids
}

func TestPushBadgesInOrder(t *testing.T) {
	slots := make(unreadSlots, 4)
	sent := make(chan *push.Receipt, 4)
	send := func(r *push.Receipt) { sent <- r }
	started, release := make(chan struct{}), make(chan struct{})
	first, ids := pushTo(1, 2)
	slots.pushWithUnread(first, ids, func(...types.Uid) (map[types.Uid]int, error) {
		close(started)
		<-release
		return map[types.Uid]int{1: 1, 2: 1}, nil
	}, send)
	<-started
	second, ids := pushTo(1)
	slots.pushWithUnread(second, ids, func(...types.Uid) (map[types.Uid]int, error) {
		return map[types.Uid]int{1: 2}, nil
	}, send)
	// Nothing in common with the first one.
	third, ids := pushTo(3)
	slots.pushWithUnread(third, ids, func(...types.Uid) (map[types.Uid]int, error) {
		return map[types.Uid]int{3: 7}, nil
	}, send)
	order := []*push.Receipt{<-sent}
	time.Sleep(50 * time.Millisecond)
	close(release)
	order = append(order, <-sent, <-sent)
	if order[0] != third {
		t.Fatal("unrelated push was delayed")
	}
	var badge int
	for _, r := range order {
		if to, ok := r.To[1]; ok && to.Unread != nil {
			badge = *to.Unread
		}
	}
	if badge != 2 {
		t.Fatal("older count replaced the newer one", badge)
	}
}

// A stuck count holds up neither the next push nor the order of the badges.
func TestPushDoesNotWaitForStuckCount(t *testing.T) {
	slots := make(unreadSlots, 4)
	sent := make(chan *push.Receipt, 4)
	send := func(r *push.Receipt) { sent <- r }
	started, release := make(chan struct{}), make(chan struct{})
	stuck, ids := pushTo(5)
	slots.pushWithUnread(stuck, ids, func(...types.Uid) (map[types.Uid]int, error) {
		close(started)
		<-release
		return map[types.Uid]int{5: 1}, nil
	}, send)
	<-started
	for range 2 {
		next, ids := pushTo(5)
		slots.pushWithUnread(next, ids, func(...types.Uid) (map[types.Uid]int, error) { return map[types.Uid]int{5: 2}, nil }, send)
		select {
		case got := <-sent:
			if got != next || got.To[5].Unread != nil {
				t.Fatal("badge may be replaced by an older one")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("push is stuck")
		}
	}
	close(release)
	if got := <-sent; got != stuck || *got.To[5].Unread != 1 {
		t.Fatal("count lost")
	}
	last, ids := pushTo(5)
	eventually(t, "slots not released", func() bool { return len(slots) == 0 })
	slots.pushWithUnread(last, ids, func(...types.Uid) (map[types.Uid]int, error) { return map[types.Uid]int{5: 3}, nil }, send)
	if got := <-sent; got.To[5].Unread == nil || *got.To[5].Unread != 3 {
		t.Fatal("no badge after recovery")
	}
}
