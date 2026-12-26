//go:build mysql

package mysql

import (
	"errors"
	"sync"
	"testing"

	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

func TestReadHighWater(t *testing.T) {
	a := messageDB(t)
	uid := store.EncodeUid(1)
	a.db.MustExec("UPDATE subscriptions SET modewant='JR',modegiven='JR'")
	for _, n := range []int{90, 50} {
		if err := a.SubsUpdate("grpRetry", uid, map[string]any{"ReadSeqId": n, "RecvSeqId": n}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for i := 1; i < 21; i++ {
		wg.Go(func() {
			if err := a.SubsUpdate("grpRetry", uid, map[string]any{"ReadSeqId": 70 + i, "RecvSeqId": 70 + i}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	var n int
	if err := a.db.Get(&n, "SELECT LEAST(readseqid,recvseqid) FROM subscriptions"); err != nil || n != 90 {
		t.Fatalf("position %d: %v", n, err)
	}
	if err := a.RemoveMember("grpRetry", uid); err != nil {
		t.Fatal(err)
	}
	sub, err := a.SubscriptionGet("grpRetry", uid, true)
	if err != nil || sub == nil || sub.DeletedAt == nil || sub.ModeGiven.IsJoiner() {
		t.Fatalf("revocation: %v %v", sub, err)
	}
	sub.ModeWant, sub.ModeGiven = types.ModeCReadOnly, types.ModeCReadOnly
	if err := a.TopicShare("grpRetry", []*types.Subscription{sub}); err != nil {
		t.Fatal(err)
	}
	sub, err = a.SubscriptionGet("grpRetry", uid, false)
	if err != nil || sub == nil || sub.ReadSeqId != 90 || sub.RecvSeqId != 90 {
		t.Fatalf("rejoin: %v %v", sub, err)
	}
}

func TestVisibleUnreadAndFileAccess(t *testing.T) {
	a := messageDB(t)
	uid, fid := store.EncodeUid(3), store.EncodeUid(2)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(3,NOW(),NOW())")

	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES('grpRetry',3,NOW(),NOW(),'JR','JR')")
	for i := 0; i < 4; i++ {
		if _, err := saveTestMessage(a, "", "test", fid.String()); err != nil {
			t.Fatal(err)
		}
	}
	a.db.MustExec("UPDATE messages SET `from`=3 WHERE seqid=2")
	a.db.MustExec("UPDATE messages SET delid=1 WHERE seqid=3")
	a.db.MustExec("INSERT INTO dellog(topic,deletedfor,delid,low,hi) VALUES('grpRetry',3,2,4,5)")
	check := func(want int) {
		t.Helper()
		counts, err := a.UserUnreadCount(uid)
		if err != nil || counts[uid] != want {
			t.Errorf("unread %v want %d: %v", counts, want, err)
		}
	}
	check(1)
	counts, err := a.UnreadByTopic(uid, "grpRetry")
	if err != nil || counts["grpRetry"] != 1 {
		t.Fatalf("badge %v: %v", counts, err)
	}
	for before, want := range map[int]int{1: 0, 2: 1, 5: 2} {
		rows, err := a.MessageGetAll("grpRetry", uid, &types.QueryOpt{Before: before})
		if err != nil || len(rows) != want {
			t.Errorf("before %d returned %d: %v", before, len(rows), err)
		}
	}
	access := func(user types.Uid, want bool) {
		t.Helper()
		got, err := a.FileAccessible(fid, user)
		if err != nil || got != want {
			t.Fatalf("access %v want %v: %v", got, want, err)
		}
	}
	access(uid, true)
	a.db.MustExec("UPDATE subscriptions SET modegiven='JW' WHERE userid=3")
	access(uid, false)
	check(0)
	a.db.MustExec("UPDATE subscriptions SET topic='chnRetry',modegiven='JR' WHERE userid=3")
	a.db.MustExec("UPDATE topics SET usebt=1")
	access(uid, true)
	check(1)
	a.db.MustExec("UPDATE messages SET delid=3 WHERE seqid IN (1,2)")
	access(uid, false)
	check(0)
	access(store.EncodeUid(1), true)
	msg := &types.Message{Topic: "grpRetry", From: uid.String(), Content: "guessed file"}
	if _, err := a.MessageSaveTransactional(msg, []string{fid.String()}, false, types.MessageDedupKey{ID: "guessed-file-12345"}); !errors.Is(err, types.ErrAttachmentMissing) {
		t.Fatalf("unauthorized re-link: %v", err)
	}
	access(uid, false)
	a.db.MustExec("INSERT INTO filemsglinks(createdat,fileid,userid) VALUES(NOW(),2,1)")
	access(uid, true)
}
