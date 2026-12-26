//go:build mysql

package mysql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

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
	if err != nil || counts["grpRetry"] != (types.TopicCounts{SeqId: 4, Unread: 1}) {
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

func TestTopicCounts(t *testing.T) {
	a := messageDB(t)
	uid := store.EncodeUid(3)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(3,NOW(),NOW())")
	a.db.MustExec("INSERT INTO topics(name,createdat,updatedat,seqid) VALUES('grpRead',NOW(),NOW(),8),('grpMuted',NOW(),NOW(),5)")
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven,readseqid) VALUES('grpRetry',3,NOW(),NOW(),'JR','JR',1),('grpRead',3,NOW(),NOW(),'JR','JR',8),('grpMuted',3,NOW(),NOW(),'JW','JR',2)")
	for range 3 {
		if _, err := saveTestMessage(a, "", "test"); err != nil {
			t.Fatal(err)
		}
	}
	// A read topic has a count of zero, an unreadable one has none.
	want := map[string]types.TopicCounts{"grpRetry": {SeqId: 3, ReadSeqId: 1, Unread: 2}, "grpRead": {SeqId: 8, ReadSeqId: 8}}
	if counts, err := a.UnreadByTopic(uid, ""); err != nil || !maps.Equal(counts, want) {
		t.Fatal(counts, err)
	}
	if counts, err := a.UnreadByTopic(uid, "grpMuted"); err != nil || len(counts) != 0 {
		t.Fatal(counts, err)
	}

	// Counting is given up long before the timeout of other queries.
	a.sqlTimeout = 10 * time.Second
	conn, err := a.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), "LOCK TABLES messages WRITE"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = a.UnreadByTopic(uid, "")
	if took := time.Since(start); err == nil || took < 900*time.Millisecond || took > 2*time.Second {
		t.Fatal("limit not applied", took, err)
	}
	if _, err := conn.ExecContext(context.Background(), "UNLOCK TABLES"); err != nil {
		t.Fatal(err)
	}
	if counts, err := a.UnreadByTopic(uid, ""); err != nil || !maps.Equal(counts, want) {
		t.Fatal("does not recover", counts, err)
	}
}

func TestMessageGetAllStopsAtLimit(t *testing.T) {
	a := messageDB(t)
	for i := range 5 {
		if _, err := saveTestMessage(a, "", fmt.Sprint("<text> ", i)); err != nil {
			t.Fatal(err)
		}
	}
	a.db.MustExec("UPDATE messages SET content=NULL WHERE seqid=1")
	full := errors.New("no more memory")
	seen := 0
	opts := &types.QueryOpt{RawContent: true, Admit: func(m *types.Message) error {
		if seen++; seen > 3 {
			return full
		}
		return nil
	}}
	if rows, err := a.MessageGetAll("grpRetry", types.ZeroUid, opts); err != full || rows != nil || seen != 4 {
		t.Fatal("query not abandoned", len(rows), err, seen)
	}
	opts.Admit = nil
	rows, err := a.MessageGetAll("grpRetry", types.ZeroUid, opts)
	if err != nil || len(rows) != 5 {
		t.Fatal(len(rows), err)
	}
	if raw, ok := rows[0].Content.(json.RawMessage); !ok || string(raw) != `"<text> 4"` {
		t.Fatalf("%T %s", rows[0].Content, rows[0].Content)
	}
	if rows[4].Content != nil {
		t.Fatal("empty content", rows[4].Content)
	}
}

// Exercise both badge paths with a backlog much larger than the display cap.
func TestUnreadBacklog(t *testing.T) {
	a := messageDB(t)
	a.db.MustExec("SET SESSION cte_max_recursion_depth=100001")
	a.db.MustExec("INSERT INTO messages(createdat,updatedat,seqid,topic,`from`) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100000) SELECT NOW(),NOW(),i,'grpRetry',1 FROM n")
	a.db.MustExec("UPDATE topics SET seqid=100000")
	var ids []types.Uid
	for id := 10; id < 26; id++ {
		a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(?,NOW(),NOW())", id)
		a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES('grpRetry',?,NOW(),NOW(),'JR','JR')", id)
		ids = append(ids, store.EncodeUid(int64(id)))
	}
	start := time.Now()
	one, err := a.UnreadByTopic(ids[0], "grpRetry")
	if err != nil {
		t.Fatal(err)
	}
	t.Log("100000 messages, 1 subscription", time.Since(start), one["grpRetry"])
	start = time.Now()
	counts, err := a.UserUnreadCount(ids...)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("100000 messages, 16 recipients", time.Since(start), counts[ids[0]])
	var plan string
	if err := a.db.Get(&plan, "EXPLAIN FORMAT=TREE "+unreadQuery, 10, int(types.StateDeleted)); err != nil {
		t.Fatal(err)
	}
	t.Log(plan)
	q := strings.Replace(unreadQuery, "IN (?)", "IN (10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25)", 1)
	if err := a.db.Get(&plan, "EXPLAIN FORMAT=TREE "+q, int(types.StateDeleted)); err != nil {
		t.Fatal(err)
	}
	t.Log(plan)
	if one["grpRetry"].Unread != 1000 {
		t.Errorf("expected 1000, got %d", one["grpRetry"].Unread)
	}
	for _, uid := range ids {
		if counts[uid] != 1000 {
			t.Fatalf("expected capped total, got %d", counts[uid])
		}
	}
}
