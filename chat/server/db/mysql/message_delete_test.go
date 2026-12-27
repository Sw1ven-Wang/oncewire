//go:build mysql

package mysql

import (
	"sync"
	"testing"

	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

func TestConcurrentDeleteNumbers(t *testing.T) {
	a := messageDB(t)
	const count = 8
	for range count {
		if _, err := saveTestMessage(a, "", "hello"); err != nil {
			t.Fatal(err)
		}
	}
	// A log entry which an interrupted deletion left ahead of the topic.
	a.db.MustExec("INSERT INTO dellog(topic,deletedfor,delid,low,hi) VALUES('grpRetry',0,3,100,101)")
	ids := make([]int, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			del := &types.DelMessage{Topic: "grpRetry", SeqIdRanges: []types.Range{{Low: i + 1}}}
			if i%2 == 1 {
				del.DeletedFor = store.EncodeUid(1).String()
			}
			var err error
			if ids[i], err = a.MessageDeleteNumbered("grpRetry", del); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	seen := map[int]bool{}
	for _, id := range ids {
		if id < 4 || id > 3+count || seen[id] {
			t.Fatalf("duplicate or unexpected number: %v", ids)
		}
		seen[id] = true
	}
	for _, table := range []string{"topics WHERE name", "subscriptions WHERE topic"} {
		var delID int
		if err := a.db.Get(&delID, "SELECT delid FROM "+table+"='grpRetry'"); err != nil || delID != 3+count {
			t.Fatal(table, delID, err)
		}
	}
	for i, id := range ids {
		var low int
		if err := a.db.Get(&low, "SELECT low FROM dellog WHERE topic='grpRetry' AND delid=?", id); err != nil || low != i+1 {
			t.Fatal(id, low, err)
		}
	}
}

func TestCommittedSeqWaitsForSave(t *testing.T) {
	a := messageDB(t)
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("UPDATE topics SET seqid=5 WHERE name='grpRetry'")
	var seq int
	done := make(chan error, 1)
	go func() {
		var err error
		seq, err = a.TopicCommittedSeqId("grpRetry")
		done <- err
	}()
	waitForMessageQuery(t, a, done, "%FROM topics%FOR UPDATE%")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || seq != 5 {
		t.Fatal(seq, err)
	}
	if seq, err := a.TopicCommittedSeqId("grpMissing"); err != nil || seq != 0 {
		t.Fatal(seq, err)
	}
}

func TestWholeDeletionPages(t *testing.T) {
	a := messageDB(t)
	a.SetMaxResults(1024)
	tx := a.db.MustBegin()
	defer tx.Rollback()
	for i := 0; i < 1025; i++ {
		tx.MustExec("INSERT INTO dellog(topic,deletedfor,delid,low,hi) VALUES('grpRetry',0,2,?,?)", 2*i+1, 2*i+2)
	}
	tx.MustExec("INSERT INTO dellog(topic,deletedfor,delid,low,hi) VALUES('grpRetry',2,2,2051,2052),('grpRetry',0,3,2050,2051),('grpRetry',0,1,2,3)")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ since, limit, wantID, wantSize int }{{2, 1024, 2, 1025}, {1, 2, 2, 1025}, {1, 1, 1, 1}, {3, 1, 3, 1}} {
		page, err := a.MessageGetDeleted("grpRetry", store.EncodeUid(1), &types.QueryOpt{Since: tc.since, Limit: tc.limit})
		if err != nil || len(page) == 0 {
			t.Fatal(err)
		}
		last := page[len(page)-1]
		if last.DelId != tc.wantID || len(last.SeqIdRanges) != tc.wantSize {
			t.Errorf("since %d limit %d: got delid=%d size=%d, want %d/%d", tc.since, tc.limit, last.DelId, len(last.SeqIdRanges), tc.wantID, tc.wantSize)
		}
	}
}
