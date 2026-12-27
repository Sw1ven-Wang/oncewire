package main

import (
	"bytes"
	"encoding/gob"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/store/types"
)

// settle pretends that the peers have been confirming the current map for a whole lease.
func settle(c *Cluster) {
	for _, n := range c.nodes {
		if ack := n.lastAck.Load(); ack != nil {
			old := *ack
			old.since = old.since.Add(-clusterLease)
			n.lastAck.Store(&old)
		}
	}
}

// Node a is cut off from b only. Node c keeps confirming the old map to a until it
// adopts the map of b. The new owners must wait until the lease of a is over.
func TestNewMapWaitsForOldLease(t *testing.T) {
	c, _ := testCluster(t) // Seen from the new owner.
	peer := c.nodes["c"]
	c.rehash([]string{"a", "c"})
	signature := c.ring.Load().Signature()
	switched := time.Now()
	ack := func() { c.recordAck(peer, signature, time.Now(), true) }
	for ack(); time.Since(switched) < clusterLease-50*time.Millisecond; ack() {
		c.lease.fenceDone.Store(c.lease.fenceWant.Load())
		if c.hasQuorum(signature) {
			t.Fatal("two owners after", time.Since(switched))
		}
		if !c.hasQuorum("") {
			t.Fatal("cannot vote")
		}
		time.Sleep(20 * time.Millisecond)
	}
	eventually(t, "new owner never serves", func() bool { ack(); return c.hasQuorum(signature) })
	if c.lease.fenceWant.Load() != 1 {
		t.Fatal("continuous confirmations caused a reload")
	}
	// The peer may have confirmed another map while it was out of reach.
	peer.lastAck.Store(&peerAck{at: time.Now().Add(-clusterLease), since: switched, signature: signature})
	if ack(); c.hasQuorum(signature) {
		t.Fatal("old confirmations counted after a gap")
	}
}

func p2pForDeletion(t *testing.T) (*TopicTestHelper, *Hub, func(int)) {
	h := &TopicTestHelper{}
	h.setUp(t, 2, types.TopicCatP2P, "p2pDelete", true)
	h.topic.meta = make(chan *ClientComMessage, 4)
	h.topic.exit = make(chan *shutDown, 1)
	hub := &Hub{topics: &sync.Map{}}
	hub.topicPut(h.topic.name, h.topic)
	return h, hub, func(user int) {
		msg := &ClientComMessage{Del: &MsgClientDel{Id: "1", What: "topic"}, MetaWhat: constMsgDelTopic, Id: "1",
			Original: h.uids[1-user].UserId(), RcptTo: h.topic.name, AsUser: h.uids[user].UserId(), init: true, sess: h.sessions[user]}
		hub.topicUnreg(h.sessions[user], h.topic.name, msg, StopDeleted)
		for len(h.topic.meta) > 0 {
			h.topic.handleMeta(<-h.topic.meta)
		}
	}
}

// Any call to Topics.Delete fails the test: it is not expected by the mock.
func TestRepeatedP2PDeleteKeepsHistory(t *testing.T) {
	h, hub, del := p2pForDeletion(t)
	defer h.tearDown()
	h.ss.EXPECT().Delete(h.topic.name, h.uids[0]).Return(nil).Times(1)
	del(0)
	del(0)
	h.finish()
	if hub.topicGet(h.topic.name) == nil || h.topic.perUser[h.uids[1]].deleted {
		t.Fatal("the other user has lost the chat")
	}
}

func TestDeleteWhileLoadingKeepsHistory(t *testing.T) {
	h, hub, del := p2pForDeletion(t)
	defer h.tearDown()
	h.topic.initialized = make(chan struct{})
	h.topic.perUser = map[types.Uid]perUserData{}
	del(0)
	h.finish()
	if hub.topicGet(h.topic.name) == nil {
		t.Fatal("deleted before it was loaded")
	}
	registerSessionVerifyOutputs(t, h.results[0], []int{http.StatusServiceUnavailable})
}

func TestP2PDeleteAndReceiptDoNotRace(t *testing.T) {
	h, hub, _ := p2pForDeletion(t)
	defer h.tearDown()
	h.topic.lastID = 1000
	h.ss.EXPECT().Update(h.topic.name, h.uids[1], gomock.Any()).Return(nil).AnyTimes()
	h.uu.EXPECT().GetUnreadCount(gomock.Any()).Return(map[types.Uid]int{}, nil).AnyTimes()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 20; i++ {
			h.topic.handleNote(&ClientComMessage{Note: &MsgClientNote{Topic: h.uids[0].UserId(), What: "recv", SeqId: i},
				Original: h.uids[0].UserId(), AsUser: h.uids[1].UserId(), sess: h.sessions[1]}, false)
		}
	}()
	for range 20 {
		hub.topicUnreg(h.sessions[0], h.topic.name, &ClientComMessage{Del: &MsgClientDel{Id: "1"}, AsUser: h.uids[0].UserId(),
			sess: h.sessions[0], init: true}, StopDeleted)
	}
	<-done
	h.finish()
}

func TestLeaveIsHandledBeforeNextJoin(t *testing.T) {
	for range 20 {
		h := &TopicTestHelper{}
		h.setUp(t, 2, types.TopicCatGrp, "grpOrder", true)
		s, uid := h.sessions[1], h.uids[1]
		h.topic.unreg = make(chan *ClientComMessage, 1)
		s.inflightReqs = newBoundedWaitGroup(4)
		s.subs = map[string]*Subscription{}
		s.addSub(h.topic.name, &Subscription{done: h.topic.unreg})
		s.leave(&ClientComMessage{Leave: &MsgClientLeave{Id: "1", Topic: h.topic.name}, Original: h.topic.name, Id: "1", AsUser: uid.UserId(), init: true, sess: s})
		s.inflightReqs.Add(1)
		h.topic.registerSession(&ClientComMessage{Sub: &MsgClientSub{Id: "2", Topic: h.topic.name}, Original: h.topic.name, RcptTo: h.topic.name,
			Id: "2", AsUser: uid.UserId(), AuthLvl: 20, init: true, sess: s})
		_, attached := h.topic.sessions[s]
		sub := s.getSub(h.topic.name)
		h.finish()
		h.tearDown()
		if !attached || sub == nil || sub.leaving.Load() || len(h.topic.unreg) != 0 {
			t.Fatal("not attached after leaving and joining", attached, sub)
		}
	}
}

func TestPurgeDoesNotWaitForWriteLoop(t *testing.T) {
	for range 300 {
		s := &Session{send: make(chan any, 8), stop: make(chan any, 1), detach: make(chan string, 1)}
		for range 8 {
			s.send <- nil
		}
		quit, done := make(chan struct{}), make(chan struct{})
		go func() {
			for {
				select {
				case <-s.send:
				case <-quit:
					return
				}
			}
		}()
		go func() { s.purgeChannels(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("cleanup is stuck")
		}
		close(quit)
	}
}

func TestDeleteReportsActualRanges(t *testing.T) {
	h := &TopicTestHelper{}
	h.setUp(t, 2, types.TopicCatGrp, "grpAge", true)
	defer h.tearDown()
	old := globals.msgDeleteAge
	defer func() { globals.msgDeleteAge = old }()
	globals.msgDeleteAge = time.Minute
	h.topic.lastID = 9
	gomock.InOrder(
		h.mm.EXPECT().DeleteList(h.topic.name, 1, types.ZeroUid, time.Minute, gomock.Any()).Return(1, []types.Range{{Low: 9, Hi: 10}}, nil),
		h.mm.EXPECT().DeleteList(h.topic.name, 2, types.ZeroUid, time.Minute, gomock.Any()).Return(2, nil, nil))
	for range 2 {
		if err := h.topic.replyDelMsg(h.sessions[0], h.uids[0], false, &ClientComMessage{Del: &MsgClientDel{What: "msg", Hard: true,
			DelSeq: []MsgRange{{LowId: 1, HiId: 10}}}, AsUser: h.uids[0].UserId(), sess: h.sessions[0], init: true}); err != nil {
			t.Fatal(err)
		}
	}
	h.finish()
	replies := h.results[0].messages
	for i, want := range []int{1, 0} {
		got := replies[i].(*ServerComMessage).Ctrl.Params.(map[string]any)["delseq"].([]MsgRange)
		if len(got) != want || want == 1 && got[0].LowId != 9 {
			t.Fatal("wrong ranges reported", got)
		}
	}
	// Others are told about the actual range only, and once.
	announced := h.hubMessages[h.topic.name]
	if len(announced) != 1 {
		t.Fatal("wrong number of announcements", len(announced))
	}
	if seq := announced[0].Pres.DelSeq; len(seq) != 1 || seq[0].LowId != 9 {
		t.Fatal("wrong range announced", seq)
	}
}

func TestDownloadLogOmitsQuery(t *testing.T) {
	output := captureMessageLogs(t)
	const secret = "query-token-canary"
	largeFileServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v0/file/s/none?auth=token&secret="+secret, nil))
	if output.Len() == 0 {
		t.Fatal("the failure is not logged")
	}
	assertSecretNotLogged(t, output.String(), secret)
}

// Replies to clients of other nodes are encoded with gob.
func TestDeleteReplyCrossesNodes(t *testing.T) {
	registerGobTypes()
	for _, seq := range [][]MsgRange{{}, {{LowId: 9}}} {
		resp := &ClusterResp{SrvMsg: NoErrParamsReply(&ClientComMessage{Id: "1"}, time.Now(), map[string]any{"del": 1, "delseq": seq})}
		var wire bytes.Buffer
		if err := gob.NewEncoder(&wire).Encode(resp); err != nil {
			t.Fatal(err)
		}
		var got ClusterResp
		if err := gob.NewDecoder(&wire).Decode(&got); err != nil {
			t.Fatal(err)
		}
		if ranges := got.SrvMsg.Ctrl.Params.(map[string]any)["delseq"].([]MsgRange); len(ranges) != len(seq) {
			t.Fatal("ranges lost", ranges)
		}
	}
}

func TestLastP2PDeleteAfterUnload(t *testing.T) {
	h, hub, _ := p2pForDeletion(t)
	defer h.tearDown()
	name := h.topic.name
	// Loaded again and in use: the request of the previous instance is void.
	hub.topicUnreg(nil, name, nil, StopDeleted)
	if hub.topicGet(name) == nil {
		t.Fatal("deleted a chat in use")
	}
	hub.topicDel(name, h.topic)
	gomock.InOrder(
		h.tt.EXPECT().DeleteUnused(name).Return(false, nil),
		h.tt.EXPECT().DeleteUnused(name).Return(true, nil))
	for range 2 {
		hub.topicUnreg(nil, name, nil, StopDeleted)
	}
	h.finish()
}

func TestOwnerDeletesGroupFromAnotherNode(t *testing.T) {
	h := &TopicTestHelper{}
	h.setUp(t, 2, types.TopicCatGrp, "grpRemote", true)
	defer h.tearDown()
	h.finish()
	hub := &Hub{topics: &sync.Map{}, unreg: make(chan *topicUnreg, 1)}
	globals.hub = hub
	msg := &ClientComMessage{Del: &MsgClientDel{Id: "1", What: "topic", Hard: true}, MetaWhat: constMsgDelTopic, Id: "1", RcptTo: h.topic.name,
		AsUser: h.uids[0].UserId(), init: true, sess: h.sessions[0]}
	h.topic.handleMeta(msg)
	if len(hub.unreg) != 1 {
		t.Fatal("the request is lost")
	}
	if req := <-hub.unreg; !req.del || req.pkt != msg || req.rcptTo != h.topic.name || req.sess != h.sessions[0] {
		t.Fatal("wrong request", req)
	}
}

// Both users of a P2P topic delete it at nodes where it is not loaded.
func TestMasterForgetsUsersGoneElsewhere(t *testing.T) {
	h, hub, _ := p2pForDeletion(t)
	defer h.tearDown()
	hub.unreg = make(chan *topicUnreg, 1)
	globals.hub = hub
	h.topic.userGone = make(chan *ClusterUserGone, 8)
	h.topic.killTimer = time.NewTimer(time.Hour)
	name, a, b := h.topic.name, h.uids[0], h.uids[1]
	c := &Cluster{}
	gone := func(uid types.Uid) {
		done := make(chan error, 1)
		go func() { done <- c.UserGone(&ClusterUserGone{Topic: name, User: uid.UserId()}, new(bool)) }()
		h.topic.handleUserGone(<-h.topic.userGone)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	gomock.InOrder(
		h.ss.EXPECT().Get(name, a, false).Return(&types.Subscription{}, nil), // Has started over.
		h.ss.EXPECT().Get(name, a, false).Return(nil, nil),
		h.ss.EXPECT().Get(name, b, false).Return(nil, nil),
		h.tt.EXPECT().DeleteUnused(name).Return(false, types.ErrInternal))
	gone(a)
	if h.topic.perUser[a].deleted {
		t.Fatal("removed a user who is back")
	}
	gone(a)
	gone(a)
	if !h.topic.perUser[a].deleted || h.topic.perUser[b].deleted || len(hub.unreg) != 0 || h.topic.isInactive() {
		t.Fatal("the other user must keep the chat")
	}
	gone(b)
	req := <-hub.unreg
	hub.topicUnreg(req.sess, req.rcptTo, req.pkt, StopDeleted)
	if hub.topicGet(name) != nil {
		t.Fatal("the old copy is still served")
	}
	h.finish()
}

// The only subscription belongs to a deleted account: it is not listed, but keeps the topic in use.
func TestLoadP2PWithDeletedAccountEnds(t *testing.T) {
	h, _, _ := p2pForDeletion(t)
	defer h.tearDown()
	name := h.topic.name
	h.tt.EXPECT().Get(name).Return(&types.Topic{}, nil).Times(3)
	h.tt.EXPECT().GetUsers(name, nil).Return(nil, nil).Times(3)
	h.tt.EXPECT().DeleteUnused(name).Return(false, nil).Times(3)
	err := initTopicP2P(&Topic{name: name, xoriginal: h.uids[1].UserId()}, &ClientComMessage{Sub: &MsgClientSub{}, AsUser: h.uids[0].UserId()})
	if err != types.ErrUserNotFound {
		t.Fatal(err)
	}
	h.finish()
}
