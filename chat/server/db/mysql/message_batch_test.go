//go:build mysql

package mysql

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	ms "github.com/go-sql-driver/mysql"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

func TestGroupBatchConfig(t *testing.T) {
	if new(adapter).configureBatch(16, 0) == nil {
		t.Fatal("unbounded batch")
	}
	for _, bad := range []int{-1, 17} {
		a := new(adapter)
		if a.configureBatch(bad, 10) == nil {
			t.Fatal("accepted", bad)
		}
	}
	for _, n := range []int{0, 1, 4, 8, 16} {
		a := &adapter{dsn: defaultDSN}
		if err := a.configureBatch(n, 10); err != nil {
			t.Fatal(err)
		}
		if a.GroupBatchSize() != max(1, n) {
			t.Fatal(n, a.GroupBatchSize())
		}
		cfg, err := ms.ParseDSN(a.dsn)
		if err != nil {
			t.Fatal(err)
		}
		if (n > 1) != (cfg.ReadTimeout > 0 && cfg.WriteTimeout > 0) {
			t.Fatal("driver timeout", n)
		}
	}
}

func groupWrite(id, text string) types.MessageWrite {
	return types.MessageWrite{
		Message: &types.Message{Topic: "grpRetry", From: store.EncodeUid(1).String(), Content: text},
		Key:     types.MessageDedupKey{ID: id, Hash: sha256.Sum256([]byte(text))}, ReadBySender: true,
	}
}

func TestGroupBatchSequences(t *testing.T) {
	a := messageDB(t)
	a.db.MustExec("UPDATE topics SET seqid=40 WHERE name='grpRetry'")
	a.db.MustExec("CREATE TRIGGER count_topic_update BEFORE UPDATE ON topics FOR EACH ROW SET @changed=COALESCE(@changed,0)+1")
	a.db.SetMaxOpenConns(1)
	const id = "batch-retry-0001"
	items := []types.MessageWrite{groupWrite(id, "same"), groupWrite(id, "same"), groupWrite(id, "conflict"), groupWrite("batch-retry-0002", "same")}
	a.MessageSaveBatch(items)
	for i, seq := range []int{41, 41, 0, 42} {
		r := items[i]
		if r.Result.Seq != seq || r.Result.Duplicate != (i == 1) || (i == 2 && !errors.Is(r.Err, types.ErrMessageIDConflict)) || (i != 2 && r.Err != nil) {
			t.Fatalf("%d: %+v %v", i, r.Result, r.Err)
		}
	}
	if !items[0].Result.CreatedAt.Equal(items[1].Result.CreatedAt) {
		t.Fatal("changed time on duplicate")
	}
	var n int
	for query, want := range map[string]int{
		"SELECT @changed": 1, "SELECT seqid FROM topics WHERE name='grpRetry'": 42,
		"SELECT COUNT(*) FROM messages": 2, "SELECT COUNT(*) FROM msgdedup": 2,
		"SELECT readseqid FROM subscriptions WHERE topic='grpRetry'": 42,
	} {
		if err := a.db.Get(&n, query); err != nil || n != want {
			t.Fatal(query, n, want, err)
		}
	}
}

func TestGroupBatchIsolateRow(t *testing.T) {
	a := messageDB(t)
	items := []types.MessageWrite{groupWrite("batch-fk-0000001", "a"), groupWrite("batch-fk-0000002", "b"), groupWrite("batch-fk-0000003", "c")}
	items[1].Message.From = store.EncodeUid(19).String()
	a.MessageSaveBatch(items)
	if items[0].Err != nil || items[1].Err == nil || items[1].Result.Seq != 0 || items[2].Err != nil || items[2].Result.Seq != 2 {
		t.Fatal("failed to isolate unknown sender", items)
	}
	checkMessageState(t, a, 2, 2, 0)
}

func TestGroupBatchRetry(t *testing.T) {
	for _, failures := range []int{1, 5} {
		a := messageDB(t)
		a.db.SetMaxOpenConns(1)
		a.db.MustExec("SET @tries=0,@failures=?", failures)
		a.db.MustExec("CREATE TRIGGER retry_batch BEFORE INSERT ON messages FOR EACH ROW BEGIN IF NEW.seqid=2 THEN SET @tries=@tries+1; IF @tries<=@failures THEN SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO=1213; END IF; END IF; END")
		items := []types.MessageWrite{groupWrite("batch-deadlock-1", "a"), groupWrite("batch-deadlock-2", "b")}
		a.MessageSaveBatch(items)
		var n int
		if err := a.db.Get(&n, "SELECT @tries"); err != nil || n != min(3, failures+1) {
			t.Fatal(n, err)
		}
		for _, item := range items {
			if (item.Err != nil) != (failures > 2) {
				t.Fatal(item.Err)
			}
		}
		if failures == 1 {
			checkMessageState(t, a, 2, 2, 0)
		} else {
			checkMessageState(t, a, 0, 0, 0)
		}
	}
}

func TestGroupBatchLockTimeout(t *testing.T) {
	a := messageDB(t)
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("UPDATE topics SET seqid=1 WHERE name='grpRetry'")
	a.txTimeout = 200 * time.Millisecond
	items := make([]types.MessageWrite, 16)
	for i := range items {
		items[i] = groupWrite(fmt.Sprintf("batch-timeout-%04d", i), "a")
	}
	start := time.Now()
	a.MessageSaveBatch(items)
	if d := time.Since(start); d < 150*time.Millisecond || d > time.Second {
		t.Fatal("expected one write timeout", d)
	}
	for i, r := range items {
		if r.Err == nil || r.Result.Seq != 0 {
			t.Fatal(i, r.Result, r.Err)
		}
	}
}

func TestGroupBatchKeepCommittedDuplicateOnRollback(t *testing.T) {
	a := messageDB(t)
	const old = "batch-committed-01"
	if _, err := saveTestMessage(a, old, "a"); err != nil {
		t.Fatal(err)
	}
	a.db.MustExec("CREATE TRIGGER batch_timeout BEFORE INSERT ON messages FOR EACH ROW BEGIN IF NEW.seqid=3 THEN SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO=1205; END IF; END")
	items := []types.MessageWrite{groupWrite(old, "a"), groupWrite("batch-new-001", "b"), groupWrite("batch-new-001", "b"), groupWrite("batch-new-002", "c")}
	a.MessageSaveBatch(items)
	if items[0].Err != nil || !items[0].Result.Duplicate || items[0].Result.Seq != 1 {
		t.Fatal("lost a previously committed result", items[0].Err, items[0].Result)
	}
	for _, item := range items[1:] {
		if item.Err == nil || item.Result.Seq != 0 {
			t.Fatal("confirmed a rolled-back message")
		}
	}
	checkMessageState(t, a, 1, 1, 0)
}

func TestGroupBatchVerificationTimeout(t *testing.T) {
	a := messageDB(t)
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("UPDATE topics SET seqid=1 WHERE name='grpRetry'")
	a.sqlTimeout = 200 * time.Millisecond
	items := make([]messageWrite, 16)
	for i := range items {
		w := groupWrite(fmt.Sprintf("batch-verify-%04d", i), "a")
		items[i] = messageWrite{MessageWrite: &w, saved: *w.Message, userID: 1}
	}
	start := time.Now()
	a.verifyMessageWrites(items, errors.New("commit interrupted"))
	if d := time.Since(start); d < 150*time.Millisecond || d > time.Second {
		t.Fatal("expected one verification timeout", d)
	}
	for i, r := range items {
		if r.Err == nil || r.Result.Seq != 0 {
			t.Fatal(i, r.Result, r.Err)
		}
	}
}
