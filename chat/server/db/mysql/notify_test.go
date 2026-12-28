//go:build mysql

package mysql

import (
	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
	"testing"
	"time"
)

func TestNotificationUpgrade(tst *testing.T) {
	a := messageDB(tst)
	if _, err := saveTestMessage(a, "", "old"); err != nil {
		tst.Fatal(err)
	}
	for _, partial := range []bool{false, true} {
		a.db.MustExec("DROP TABLE IF EXISTS notify_tasks")
		a.db.MustExec("DROP TABLE IF EXISTS notify_outbox")
		if !partial {
			a.db.MustExec("ALTER TABLE messages DROP COLUMN notifyroute")
		}
		if err := a.updateDbVersion(118); err != nil {
			tst.Fatal(err)
		}
		if err := a.UpgradeDb(); err != nil {
			tst.Fatal(err)
		}
		if v, err := a.GetDbVersion(); err != nil || v != 120 {
			tst.Fatal(v, err)
		}
		var n int
		if err := a.db.Get(&n, "SELECT COUNT(*) FROM messages WHERE notifyroute=0 AND JSON_UNQUOTE(content)='old'"); err != nil || n != 1 {
			tst.Fatal(n, err)
		}
	}
}

func notificationPair(test *testing.T, a *adapter) *t.Message {
	u, v := store.EncodeUid(1), store.EncodeUid(2)
	name := u.P2PName(v)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(2,NOW(),NOW())")
	a.db.MustExec("INSERT INTO topics(name,createdat,updatedat) VALUES(?,NOW(),NOW())", name)
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES(?,1,NOW(),NOW(),'JRP','JRP'),(?,2,NOW(),NOW(),'JRP','JRP')", name, name)
	return &t.Message{Topic: name, From: u.String(), Content: "test"}
}
func TestNotificationWrites(test *testing.T) {
	a := messageDB(test)
	m := notificationPair(test, a)
	save := func(id string) t.MessageSaveResult {
		r, err := a.MessageSaveTransactional(m, nil, false, t.MessageDedupKey{ID: id})
		if err != nil {
			test.Fatal(err)
		}
		return r
	}
	save("old")
	remaining := 4
	a.ConfigureNotifications(func() bool { remaining--; return remaining >= 0 }, 6*time.Hour)
	if !save("old").Duplicate {
		test.Fatal("retry of old message")
	}
	save("")
	for _, key := range []string{"replace", "webrtc"} {
		m.Head = t.KVMap{key: "x"}
		save(key)
	}
	m.Head = nil
	save("new")
	if !save("new").Duplicate {
		test.Fatal("retry of new message")
	}
	writes := make([]t.MessageWrite, 3)
	for i, k := range []string{"a", "a", "b"} {
		copy := *m
		writes[i] = t.MessageWrite{Message: &copy, Key: t.MessageDedupKey{ID: k}}
	}
	a.MessageSaveBatch(writes)
	for i, w := range writes {
		if w.Err != nil || w.Result.Duplicate != (i == 1) {
			test.Fatal(i, w.Err, w.Result)
		}
	}
	save("over-cap")
	if _, err := saveTestMessage(a, "grp", "other"); err != nil {
		test.Fatal(err)
	}
	var got string
	if err := a.db.Get(&got, "SELECT GROUP_CONCAT(notifyroute ORDER BY seqid) FROM messages WHERE topic=?", m.Topic); err != nil || got != "0,1,0,0,1,1,1,2" {
		test.Fatal(got, err)
	}
	if err := a.db.Get(&got, "SELECT GROUP_CONCAT(seqid ORDER BY msgid) FROM notify_outbox WHERE sender=1 AND recipient=2 AND instance<>''"); err != nil || got != "2,5,6,7" {
		test.Fatal(got, err)
	}
	page, err := a.MessageGetAll(m.Topic, t.ZeroUid, nil)
	if err != nil || len(page) != 8 || page[0].NotifyRoute != 2 || page[1].NotifyRoute != 1 || page[7].NotifyRoute != 0 {
		test.Fatal("recovery route", err)
	}
	// MySQL counts visible rows for badges, including when the next push is a group message.
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES('grpRetry',2,NOW(),NOW(),'JRP','JRP')")
	v := store.EncodeUid(2)
	if counts, err := a.UserUnreadCount(v); err != nil || counts[v] != 9 {
		test.Fatal(counts, err)
	}
}
