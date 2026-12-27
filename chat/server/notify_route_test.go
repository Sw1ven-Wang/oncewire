package main

import (
	t "github.com/tinode/chat/server/store/types"
	"testing"
)

func TestNotificationRouteDuringReplay(test *testing.T) {
	old := globals.usersUpdate
	globals.usersUpdate = make(chan *UserCacheReq, 10)
	defer func() { globals.usersUpdate = old }()
	for _, route := range []uint8{0, 1, 2} {
		var h TopicTestHelper
		h.setUp(test, 2, t.TopicCatP2P, t.Uid(1).P2PName(2), true)
		h.mm.EXPECT().GetAll(h.topic.name, t.ZeroUid, &t.QueryOpt{Since: 1, Before: 2, Limit: 100}).Return([]t.Message{{SeqId: 1, From: h.uids[0].String(), NotifyRoute: route}}, nil)
		if !h.topic.recoverBroadcasts(1) {
			test.Fatal("failed to recover")
		}
		h.finish()
		if len(h.results[1].messages) != 1 {
			test.Fatal("missing broadcast")
		}
		if len(globals.usersUpdate) == 0 {
			test.Fatal("missing unread update")
		}
		for len(globals.usersUpdate) > 0 {
			update := <-globals.usersUpdate
			if (update.PushRcpt != nil) != (route == 0) {
				test.Fatal("incorrect legacy push", route)
			}
		}
		h.tearDown()
	}
}
