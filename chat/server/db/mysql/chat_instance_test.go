//go:build mysql

package mysql

import (
	"encoding/json"
	"testing"

	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

// Stop immediately after GetUsers. Another connection completes both deletes before TopicShare.
func TestRestoreAfterParentDeleted(t *testing.T) {
	a := messageDB(t)
	u, v := store.EncodeUid(1), store.EncodeUid(2)
	name := u.P2PName(v)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(2,NOW(),NOW())")
	a.db.MustExec("INSERT INTO topics(name,access,createdat,updatedat,touchedat) VALUES(?,JSON_OBJECT(),NOW(),NOW(),NOW())", name)
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES(?,1,NOW(),NOW(),'JR','JR'),(?,2,NOW(),NOW(),'JR','JR')", name, name)
	parent, err := a.TopicGet(name)
	if err != nil || parent.Instance == "" {
		t.Fatal(err)
	}
	if err := a.SubsDelete(name, u); err != nil {
		t.Fatal(err)
	}
	subs, err := a.UsersForTopic(name, false, nil)
	if err != nil || len(subs) != 1 {
		t.Fatalf("remaining subscriptions %d %v", len(subs), err)
	}
	other := new(adapter)
	cfg, err := json.Marshal(map[string]string{"dsn": a.dsn})
	if err != nil {
		t.Fatal(err)
	}
	if err = other.Open(cfg); err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	done := make(chan error, 1)
	go func() {
		change, err := other.DeleteChatSubscription(name, v, parent.Instance)
		if err == nil && !change.Final {
			err = types.ErrInternal
		}
		done <- err
	}()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	s := &types.Subscription{Topic: name, User: u.String()}
	s.Instance = parent.Instance
	s.InitTimes()
	if err := a.TopicShare(name, []*types.Subscription{s}); err == nil {
		t.Error("restored a subscription after the parent disappeared")
	}
	var n int
	if err := a.db.Get(&n, "SELECT COUNT(*) FROM subscriptions WHERE topic=?", name); err != nil || n != 0 {
		t.Fatal("orphans", n, err)
	}
	a.db.MustExec("INSERT INTO topics(name,access,createdat,updatedat,touchedat) VALUES(?,JSON_OBJECT(), ?,NOW(),NOW())", name, parent.CreatedAt)
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat) VALUES(?,2,NOW(),NOW())", name)
	if err := a.TopicShare(name, []*types.Subscription{s}); err != types.ErrChatInstance {
		t.Fatal("stale restore", err)
	}
	m := &types.Message{Topic: name, From: u.String(), Content: "test", Instance: parent.Instance}
	if _, err := a.MessageSaveTransactional(m, nil, false, types.MessageDedupKey{ID: "stale-publish-0001"}); err != types.ErrChatInstance {
		t.Fatal("stale publish", err)
	}
	fresh, err := a.TopicGet(name)
	if err != nil || fresh.Instance == parent.Instance || fresh.SeqId != 0 {
		t.Fatal("wrong replacement", err)
	}
	s.Instance = fresh.Instance
	if err := a.TopicShare(name, []*types.Subscription{s}); err != nil {
		t.Fatal("fresh restore", err)
	}
	if d, err := a.DeleteChatSubscription(name, v, s.Instance); err != nil || d.Final {
		t.Fatal("one left", err)
	}
	if d, err := a.DeleteChatSubscription(name, u, s.Instance); err != nil || !d.Final {
		t.Fatal("last left", err)
	}
	if fresh, err = a.TopicGet(name); err != nil || fresh != nil {
		t.Fatal("parent remains", err)
	}
}
