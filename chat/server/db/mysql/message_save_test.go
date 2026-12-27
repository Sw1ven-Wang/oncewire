//go:build mysql

package mysql

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	ms "github.com/go-sql-driver/mysql"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

func messageDB(t *testing.T) *adapter {
	t.Helper()
	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_MYSQL_DSN is unset; requires a MySQL server with CREATE DATABASE privileges")
	}
	cfg, err := ms.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	// Never reset or drop the database named in the supplied DSN.
	cfg.DBName = fmt.Sprintf("tinode_retry_%d", time.Now().UnixNano())
	cfg.ParseTime = true
	config, _ := json.Marshal(map[string]string{"dsn": cfg.FormatDSN()})
	a := new(adapter)
	if err := a.Open(config); err != nil {
		t.Fatal(err)
	}
	if err := a.CreateDb(false); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := a.db.Exec("DROP DATABASE " + cfg.DBName); err != nil {
			t.Error(err)
		}
		a.Close()
	})
	// CreateDb uses USE on its DDL connection. Reopen for the concurrent pool.
	a.Close()
	if err := a.Open(config); err != nil {
		t.Fatal(err)
	}
	if err := a.CheckDbVersion(); err != nil {
		t.Fatal(err)
	}
	initMessageUIDs(t)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(1,NOW(),NOW())")
	a.db.MustExec("INSERT INTO topics(name,createdat,updatedat) VALUES('grpRetry',NOW(),NOW())")
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat) VALUES('grpRetry',1,NOW(),NOW())")
	a.db.MustExec("INSERT INTO fileuploads(id,userid,createdat,updatedat,status,mimetype,size,location) VALUES(2,1,NOW(),NOW(),1,'text/plain',1,'test')")
	return a
}

func initMessageUIDs(t *testing.T) {
	var gen types.UidGenerator
	if err := gen.Init(1, make([]byte, 16)); err != nil {
		t.Fatal(err)
	}
	store.SetTestUidGenerator(gen)
}

func saveTestMessage(a *adapter, id, content string, files ...string) (types.MessageSaveResult, error) {
	msg := &types.Message{Topic: "grpRetry", From: store.EncodeUid(1).String(), Content: content, SeqId: 99}
	key := types.MessageDedupKey{ID: id, Hash: sha256.Sum256([]byte(content))}
	return a.MessageSaveTransactional(msg, files, true, key)
}

func checkMessageState(t *testing.T, a *adapter, seq, keys, links int) {
	t.Helper()
	for query, want := range map[string]int{
		"SELECT seqid FROM topics WHERE name='grpRetry'": seq,
		"SELECT readseqid FROM subscriptions":            seq,
		"SELECT recvseqid FROM subscriptions":            seq,
		"SELECT COUNT(*) FROM messages":                  seq,
		"SELECT COUNT(*) FROM msgdedup":                  keys,
		"SELECT COUNT(*) FROM filemsglinks":              links,
	} {
		var got int
		if err := a.db.Get(&got, query); err != nil || got != want {
			t.Fatalf("%s got %d want %d: %v", query, got, want, err)
		}
	}
}

func TestMessageRetry(t *testing.T) {
	a := messageDB(t)
	const id = "retry-1234567890"
	fid := store.EncodeUid(2).String()
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan types.MessageSaveResult, 20)
	for range cap(results) {
		wg.Go(func() {
			<-start
			result, err := saveTestMessage(a, id, "hello", fid)
			if err != nil {
				t.Error(err)
			}
			results <- result
		})
	}
	close(start)
	wg.Wait()
	close(results)
	first := 0
	var stamp time.Time
	for result := range results {
		if !result.Duplicate {
			first++
		}
		if stamp.IsZero() {
			stamp = result.CreatedAt
		}
		if result.Seq != 1 || !result.CreatedAt.Equal(stamp) || result.Deleted || result.MarkedRead == result.Duplicate {
			t.Fatalf("unexpected result %+v", result)
		}
	}
	if first != 1 {
		t.Fatalf("got %d first commits", first)
	}
	checkMessageState(t, a, 1, 1, 1)
	if _, err := saveTestMessage(a, id, "changed", fid); !errors.Is(err, types.ErrMessageIDConflict) {
		t.Fatalf("conflict: %v", err)
	}
	if result, err := saveTestMessage(a, "Retry-1234567890", "hello", fid); err != nil || result.Seq != 2 || result.Duplicate {
		t.Fatal(result, err)
	}
	checkMessageState(t, a, 2, 2, 2)
	if err := a.MessageDeleteList("grpRetry", &types.DelMessage{DelId: 1, SeqIdRanges: []types.Range{{Low: 1}}}); err != nil {
		t.Fatal(err)
	}
	if result, err := saveTestMessage(a, id, "hello", fid); err != nil || !result.Duplicate || !result.Deleted || result.Seq != 1 || !result.CreatedAt.Equal(stamp) {
		t.Fatal(result, err)
	}
	checkMessageState(t, a, 2, 2, 1)
	if _, err := saveTestMessage(a, "badfile-12345678", "hello", fid, store.EncodeUid(3).String()); err == nil {
		t.Fatal("missing file must roll back")
	}
	checkMessageState(t, a, 2, 2, 1)
	for range 2 {
		if _, err := saveTestMessage(a, "", "hello"); err != nil {
			t.Fatal(err)
		}
	}
	checkMessageState(t, a, 4, 2, 1)
	if err := a.UserDelete(store.EncodeUid(1), true); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := a.db.Get(&n, "SELECT COUNT(*) FROM msgdedup"); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestMessageUpgrade(t *testing.T) {
	a := messageDB(t)
	if _, err := saveTestMessage(a, "", "old"); err != nil {
		t.Fatal(err)
	}
	for _, interrupted := range []bool{false, true} {
		a.db.MustExec("DROP TABLE IF EXISTS msgdedup")
		if err := a.updateDbVersion(116); err != nil {
			t.Fatal(err)
		}
		if interrupted {
			a.db.MustExec(createMessageDedupTable)
		}
		if err := a.UpgradeDb(); err != nil {
			t.Fatal(err)
		}
		if err := a.CheckDbVersion(); err != nil {
			t.Fatal(err)
		}
		checkMessageState(t, a, 1, 0, 0)
		var old string
		if err := a.db.Get(&old, "SELECT JSON_UNQUOTE(content) FROM messages WHERE seqid=1"); err != nil || old != "old" {
			t.Fatal(old, err)
		}
	}
	if _, err := saveTestMessage(a, "retry-1234567890", "new"); err != nil {
		t.Fatal(err)
	}
	checkMessageState(t, a, 2, 1, 0)
	if err := a.TopicDelete("grpRetry", false, true); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := a.db.Get(&n, "SELECT COUNT(*) FROM msgdedup"); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestVerifyCommitRejectsRecreatedTopic(t *testing.T) {
	a := messageDB(t)
	sender := store.EncodeUid(1)
	msg := &types.Message{Topic: sender.P2PName(store.EncodeUid(2)), From: sender.String(), Content: "payload"}
	a.db.MustExec("INSERT INTO topics(name,createdat,updatedat) VALUES(?,NOW(),NOW())", msg.Topic)
	if err := a.db.Get(&msg.Instance, "SELECT "+chatInstance+" FROM topics t WHERE name=?", msg.Topic); err != nil || msg.Instance == "" {
		t.Fatal("missing instance", err)
	}
	key := types.MessageDedupKey{ID: "ambiguous-commit", Hash: sha256.Sum256([]byte("payload"))}
	result, err := a.MessageSaveTransactional(msg, nil, false, key)
	if err != nil {
		t.Fatal(err)
	}
	// Even an exact match of the message and its dedup key cannot prove the instance.
	a.db.MustExec("UPDATE topics SET createdat = createdat + INTERVAL 1 SECOND WHERE name=?", msg.Topic)
	if _, err := a.verifyMessageCommit(msg, 1, key, result, errors.New("lost commit reply")); !errors.Is(err, types.ErrChatInstance) {
		t.Fatalf("verified a commit against a different topic instance: %v", err)
	}
}
