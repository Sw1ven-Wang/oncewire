//go:build mysql

package mysql

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

func TestMissingMessageAttachment(t *testing.T) {
	logs.Init(os.Stderr, "stdFlags")
	a := messageDB(t)
	missing, valid := store.EncodeUid(3).String(), store.EncodeUid(2).String()
	if _, err := saveTestMessage(a, "retry-1234567890", "hello", valid, missing); !errors.Is(err, types.ErrAttachmentMissing) {
		t.Errorf("expected missing attachment, got %v", err)
	}
	checkMessageState(t, a, 0, 0, 0)
	if _, err := saveTestMessage(a, "", "hello", missing, valid); err != nil {
		t.Fatal(err)
	}
	checkMessageState(t, a, 1, 0, 1)
	a.db.MustExec("DELETE FROM subscriptions")
	a.db.MustExec("DELETE FROM users")
	if _, err := saveTestMessage(a, "other-1234567890", "hello"); err == nil || errors.Is(err, types.ErrAttachmentMissing) {
		t.Fatal("wrong classification for missing sender", err)
	}
}

func TestMessageDeletedTopic(t *testing.T) {
	a := messageDB(t)
	if _, err := saveTestMessage(a, "retry-1234567890", "hello"); err != nil {
		t.Fatal(err)
	}
	for _, hard := range []bool{false, true} {
		if err := a.TopicDelete("grpRetry", false, hard); err != nil {
			t.Fatal(err)
		}
		if _, err := saveTestMessage(a, "retry-1234567890", "hello"); !errors.Is(err, types.ErrNotFound) {
			t.Errorf("hard=%v got %v", hard, err)
		}
	}
}

func TestMessageDeleteOwner(t *testing.T) {
	a := messageDB(t)
	a.db.MustExec("UPDATE topics SET owner=1 WHERE name='grpRetry'")
	if _, err := saveTestMessage(a, "retry-1234567890", "hello"); err != nil {
		t.Fatal(err)
	}
	if err := a.UserDelete(store.EncodeUid(1), true); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := a.db.Get(&n, "SELECT COUNT(*) FROM msgdedup"); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestUserUpdateDeadlock(t *testing.T) {
	a := messageDB(t)
	a.db.SetMaxOpenConns(1)
	a.db.MustExec(`CREATE TRIGGER fail_update BEFORE UPDATE ON users FOR EACH ROW
 BEGIN SET @attempts=COALESCE(@attempts,0)+1;
 IF @attempts<=@failures THEN SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO=1213; END IF; END`)
	for _, n := range []int{1, 4} {
		a.db.MustExec("SET @attempts=0,@failures=?", n)
		err := a.UserUpdate(store.EncodeUid(1), map[string]any{"State": types.StateSuspended})
		var attempts int
		if e := a.db.Get(&attempts, "SELECT @attempts"); e != nil || attempts != min(n+1, 3) || (err != nil) != (n >= 3) {
			t.Fatalf("failures=%d attempts=%d err=%v query=%v", n, attempts, err, e)
		}
	}
}

// Wait for the other connection to reach its locking statement before
// releasing the test transaction. Filter by our isolated test database.
func waitForMessageQuery(t *testing.T, a *adapter, done <-chan error, pattern string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("%s returned before lock release: %v", pattern, err)
		case <-deadline:
			t.Fatalf("timed out waiting for %s", pattern)
		case <-time.After(20 * time.Millisecond):
			var n int
			if err := a.db.Get(&n, `SELECT COUNT(*) FROM information_schema.processlist
				WHERE db=DATABASE() AND id<>CONNECTION_ID() AND info LIKE ?`, pattern); err != nil {
				t.Fatal(err)
			}
			if n != 0 {
				return
			}
		}
	}
}

func TestVerifyCommitWaitsForTopic(t *testing.T) {
	a := messageDB(t)
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("UPDATE topics SET seqid=1 WHERE name='grpRetry'")
	msg := &types.Message{Topic: "grpRetry", SeqId: 1, From: store.EncodeUid(1).String(), Content: "hello"}
	msg.InitTimes()
	if err := insertMessage(t.Context(), tx, msg); err != nil {
		t.Fatal(err)
	}
	key := types.MessageDedupKey{ID: "retry-1234567890"}
	tx.MustExec("INSERT INTO msgdedup VALUES('grpRetry',1,?,1,?,?)", key.ID, key.Hash[:], msg.CreatedAt)
	done := make(chan error, 1)
	go func() {
		_, err := a.verifyMessageCommit(msg, 1, key, types.MessageSaveResult{}, errors.New("unknown commit"))
		done <- err
	}()
	waitForMessageQuery(t, a, done, "%FROM topics%FOR UPDATE%")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTopicDeleteLockOrder(t *testing.T) {
	a := messageDB(t)
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("UPDATE topics SET seqid=1 WHERE name='grpRetry'")
	done := make(chan error, 1)
	go func() { done <- a.TopicDelete("grpRetry", false, true) }()
	waitForMessageQuery(t, a, done, "%topics%")
	var id int
	if err := tx.Get(&id, "SELECT id FROM subscriptions WHERE topic='grpRetry' FOR UPDATE NOWAIT"); err != nil {
		t.Error("subscription locked before topic", err)
	}
	tx.Rollback()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestFileDeleteUnusedRechecksLinks(t *testing.T) {
	a := messageDB(t)
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("UPDATE fileuploads SET size=2 WHERE id=2")
	done := make(chan error, 1)
	go func() {
		locations, err := a.FileDeleteUnused(time.Time{}, 1)
		if len(locations) != 0 {
			err = errors.New("returned a linked file for external deletion")
		}
		done <- err
	}()
	waitForMessageQuery(t, a, done, "DELETE%fileuploads%")
	tx.MustExec("INSERT INTO filemsglinks(createdat,fileid,userid) VALUES(NOW(),2,1)")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var n int
	if err := a.db.Get(&n, "SELECT COUNT(*) FROM filemsglinks"); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	a.db.MustExec("DELETE FROM filemsglinks")
	if loc, err := a.FileDeleteUnused(time.Time{}, 1); err != nil || len(loc) != 1 || loc[0] != "test" {
		t.Fatal(loc, err)
	}
}

func TestTopicDeleteUnused(t *testing.T) {
	a := messageDB(t)
	if _, err := saveTestMessage(a, "retry-1234567890", "hello"); err != nil {
		t.Fatal(err)
	}
	if deleted, err := a.TopicDeleteUnused("grpRetry"); err != nil || deleted {
		t.Fatal("deleted a topic in use", deleted, err)
	}
	a.db.MustExec("UPDATE subscriptions SET deletedat=NOW() WHERE topic='grpRetry'")

	// Another node deletes the topic and creates it anew after this one has found no subscribers.
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("UPDATE topics SET seqid=0 WHERE name='grpRetry'")
	type result struct {
		deleted bool
		err     error
	}
	res, done := make(chan result, 1), make(chan error, 1)
	go func() {
		deleted, err := a.TopicDeleteUnused("grpRetry")
		res <- result{deleted, err}
		done <- err
	}()
	waitForMessageQuery(t, a, done, "%FROM topics%FOR UPDATE%")
	tx.MustExec("UPDATE subscriptions SET deletedat=NULL WHERE topic='grpRetry'")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if r := <-res; r.err != nil || r.deleted {
		t.Fatal("deleted the new topic", r)
	}

	a.db.MustExec("UPDATE subscriptions SET deletedat=NOW() WHERE topic='grpRetry'")
	for range 2 {
		if deleted, err := a.TopicDeleteUnused("grpRetry"); err != nil || !deleted {
			t.Fatal("not deleted", deleted, err)
		}
	}
	for _, table := range []string{"topics WHERE name", "subscriptions WHERE topic", "messages WHERE topic"} {
		var n int
		if err := a.db.Get(&n, "SELECT COUNT(*) FROM "+table+"='grpRetry'"); err != nil || n != 0 {
			t.Error("left in", table, n, err)
		}
	}
}
