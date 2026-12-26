//go:build mysql

package mysql

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tinode/chat/server/store"
)

// Signup is the only path allowed to claim an upload made before login.
func TestClaimSignupAvatar(t *testing.T) {
	a := messageDB(t)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(3,NOW(),NOW()),(4,NOW(),NOW())")
	a.db.MustExec(`INSERT INTO fileuploads(id,userid,createdat,updatedat,status,mimetype,size,location) VALUES
		(10,0,NOW(),NOW(),1,'image/png',1,'a'),(11,NULL,NOW(),NOW(),1,'image/png',1,'b'),
		(12,0,NOW(),NOW(),1,'image/png',1,'c'),(13,0,NOW(),NOW(),0,'image/png',1,'d'),
		(14,0,NOW(),NOW(),1,'image/png',1,'e')`)
	first, err := saveTestMessage(a, "", "referenced")
	if err != nil {
		t.Fatal(err)
	}
	a.db.MustExec("INSERT INTO filemsglinks(createdat,fileid,msgid) SELECT NOW(),12,id FROM messages WHERE seqid=?", first.Seq)
	for _, tc := range []struct {
		name string
		file int64
		want bool
	}{
		{"no uploader", 10, true},
		{"already referenced by a profile", 10, false},
		{"null uploader", 11, true},
		{"has an uploader", 2, false},
		{"referenced by a message", 12, false},
		{"unfinished upload", 13, false},
		{"missing", 99, false},
	} {
		if ok, err := a.FileClaimAvatar(store.EncodeUid(3), store.EncodeUid(tc.file)); err != nil || ok != tc.want {
			t.Errorf("%s: claimed %v err %v", tc.name, ok, err)
		}
	}
	// Concurrent signups naming the same file: exactly one may own it.
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			ok, err := a.FileClaimAvatar(store.EncodeUid(int64(3+i%2)), store.EncodeUid(14))
			if err != nil {
				t.Error(err)
			}
			if ok {
				wins.Add(1)
			}
		})
	}
	wg.Wait()
	var links int
	if err := a.db.Get(&links, "SELECT COUNT(*) FROM filemsglinks WHERE fileid=14"); err != nil || links != 1 || wins.Load() != 1 {
		t.Fatalf("links %d wins %d err %v", links, wins.Load(), err)
	}
}

// A reference committed while the claim waits must be seen by its check.
func TestClaimSignupAvatarRechecksLinks(t *testing.T) {
	a := messageDB(t)
	a.db.MustExec("UPDATE fileuploads SET userid=0 WHERE id=2")
	tx := a.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec("INSERT INTO filemsglinks(createdat,fileid,topic) VALUES(NOW(),2,'grpRetry')")
	done := make(chan error, 1)
	go func() {
		ok, err := a.FileClaimAvatar(store.EncodeUid(1), store.EncodeUid(2))
		if ok {
			err = errors.New("claimed a referenced file")
		}
		done <- err
	}()
	waitForMessageQuery(t, a, done, "SELECT%fileuploads%FOR UPDATE%")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
