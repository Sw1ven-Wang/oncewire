//go:build mysql

package mysql

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

func testSHA(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestChunkedUpgrade117To118(t *testing.T) {
	a := messageDB(t)
	if _, err := saveTestMessage(a, "", "preserve-me"); err != nil {
		t.Fatal(err)
	}
	for _, interrupted := range []bool{false, true} {
		a.db.MustExec("DROP TABLE IF EXISTS chunkparts")
		a.db.MustExec("DROP TABLE IF EXISTS chunkuploads")
		if err := a.updateDbVersion(117); err != nil {
			t.Fatal(err)
		}
		if interrupted {
			a.db.MustExec(createChunkUploadsTable)
		}
		if err := a.UpgradeDb(); err != nil {
			t.Fatalf("interrupted=%v UpgradeDb: %v", interrupted, err)
		}
		if err := a.CheckDbVersion(); err != nil {
			t.Fatalf("interrupted=%v CheckDbVersion: %v", interrupted, err)
		}
		if got, err := a.GetDbVersion(); err != nil || got != 118 {
			t.Fatalf("version=%d want 118 err=%v", got, err)
		}
		var old string
		if err := a.db.Get(&old, "SELECT JSON_UNQUOTE(content) FROM messages WHERE seqid=1"); err != nil || old != "preserve-me" {
			t.Fatalf("existing message changed: %q err=%v", old, err)
		}
	}
}

func TestChunkedCanWriteTopic(t *testing.T) {
	a := messageDB(t)
	u1 := store.EncodeUid(1)
	u2 := store.EncodeUid(3)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(3,NOW(),NOW())")
	a.db.MustExec("UPDATE subscriptions SET modewant='JRW', modegiven='JRW' WHERE topic='grpRetry' AND userid=1")

	ok, err := a.CanWriteTopic(u1, "grpRetry")
	if err != nil || !ok {
		t.Fatalf("u1 write grpRetry = %v, %v; want true", ok, err)
	}
	ok, err = a.CanWriteTopic(u2, "grpRetry")
	if err != nil || ok {
		t.Fatalf("non-member write grpRetry = %v, %v; want false", ok, err)
	}

	// Read-only member cannot write.
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES('grpRetry',3,NOW(),NOW(),'JR','JR')")
	if ok, err := a.CanWriteTopic(u2, "grpRetry"); err != nil || ok {
		t.Fatalf("read-only write = %v, %v; want false", ok, err)
	}

	// Grant W -> can write.
	a.db.MustExec("UPDATE subscriptions SET modewant='JRW', modegiven='JRW' WHERE topic='grpRetry' AND userid=3")
	if ok, err := a.CanWriteTopic(u2, "grpRetry"); err != nil || !ok {
		t.Fatalf("writer write = %v, %v; want true", ok, err)
	}

	// Remove member -> cannot write.
	if err := a.RemoveMember("grpRetry", u2); err != nil {
		t.Fatal(err)
	}
	if ok, err := a.CanWriteTopic(u2, "grpRetry"); err != nil || ok {
		t.Fatalf("removed member write = %v, %v; want false", ok, err)
	}

	// Channel reader cannot write.
	a.db.MustExec("UPDATE topics SET usebt=1 WHERE name='grpRetry'")
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES('chnRetry',3,NOW(),NOW(),'JR','JR')")
	if ok, err := a.CanWriteTopic(u2, "grpRetry"); err != nil || ok {
		t.Fatalf("channel reader write = %v, %v; want false", ok, err)
	}

	// P2P topic with JW allows write.
	p2p := u1.P2PName(u2)
	a.db.MustExec("INSERT INTO topics(name,createdat,updatedat) VALUES(?,NOW(),NOW())", p2p)
	a.db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES(?,1,NOW(),NOW(),'JRWP','JRWP')", p2p)
	if ok, err := a.CanWriteTopic(u1, p2p); err != nil || !ok {
		t.Fatalf("p2p write = %v, %v; want true", ok, err)
	}
}

func TestChunkedCreateIdempotencyAndQuota(t *testing.T) {
	a := messageDB(t)
	uid := store.EncodeUid(1)
	now := types.TimeNow()

	u := &types.ChunkedUpload{
		Id:        store.EncodeUid(1001).String(),
		UserId:    uid,
		ClientKey: "uuid-key-1",
		Topic:     "grpRetry",
		Name:      "big.bin",
		MimeType:  "application/octet-stream",
		Size:      1024,
		ChunkSize: 512,
		Chunks:    2,
		SHA256:    testSHA("whole"),
		State:     types.ChunkedStateUploading,
		CreatedAt: now,
		UpdatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}
	quota := types.ChunkedQuota{MaxSessionsPerUser: 2, MaxBytesPerUser: 2048}

	got, created, err := a.ChunkedCreate(u, quota)
	if err != nil || !created || got.Id != u.Id {
		t.Fatalf("first create: got=%+v created=%v err=%v", got, created, err)
	}

	// Same key + same fields -> idempotent existing session, created=false.
	uDup := *u
	uDup.Id = store.EncodeUid(1002).String()
	got2, created2, err := a.ChunkedCreate(&uDup, quota)
	if err != nil || created2 || got2.Id != u.Id {
		t.Fatalf("idempotent create: got=%+v created=%v err=%v", got2, created2, err)
	}

	// Same key + different size/name/sha256/topic -> conflict.
	uDiff := *u
	uDiff.Id = store.EncodeUid(1003).String()
	uDiff.Size = 2048
	if _, _, err := a.ChunkedCreate(&uDiff, quota); !errors.Is(err, types.ErrChunkedConflict) {
		t.Fatalf("diff size want conflict, got %v", err)
	}

	// Byte quota exceeded on second session.
	uBig := *u
	uBig.Id = store.EncodeUid(1004).String()
	uBig.ClientKey = "uuid-key-big"
	uBig.Size = 1500
	if _, _, err := a.ChunkedCreate(&uBig, quota); !errors.Is(err, types.ErrChunkedQuotaExceeded) {
		t.Fatalf("byte quota want ErrChunkedQuotaExceeded, got %v", err)
	}

	// Second session within byte quota succeeds.
	u2 := *u
	u2.Id = store.EncodeUid(1005).String()
	u2.ClientKey = "uuid-key-2"
	u2.Size = 1024
	if _, created, err := a.ChunkedCreate(&u2, quota); err != nil || !created {
		t.Fatalf("second session: created=%v err=%v", created, err)
	}

	// Third session exceeds session count quota.
	u3 := *u
	u3.Id = store.EncodeUid(1006).String()
	u3.ClientKey = "uuid-key-3"
	u3.Size = 1
	if _, _, err := a.ChunkedCreate(&u3, quota); !errors.Is(err, types.ErrChunkedQuotaExceeded) {
		t.Fatalf("session count quota want ErrChunkedQuotaExceeded, got %v", err)
	}

	// Cancelling u2 frees quota so u3 can be created.
	if _, err := a.ChunkedCancel(u2.Id, uid); err != nil {
		t.Fatal(err)
	}
	if _, created, err := a.ChunkedCreate(&u3, quota); err != nil || !created {
		t.Fatalf("after cancel create u3: created=%v err=%v", created, err)
	}
}

func TestChunkedPartsAnd20ConcurrentClaims(t *testing.T) {
	a := messageDB(t)
	uid := store.EncodeUid(1)
	other := store.EncodeUid(3)
	a.db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(3,NOW(),NOW())")
	now := types.TimeNow()

	u := &types.ChunkedUpload{
		Id:        store.EncodeUid(2001).String(),
		UserId:    uid,
		ClientKey: "uuid-race",
		Topic:     "grpRetry",
		Name:      "race.bin",
		MimeType:  "application/octet-stream",
		Size:      1500,
		ChunkSize: 512,
		Chunks:    3,
		SHA256:    testSHA("race-file"),
		State:     types.ChunkedStateUploading,
		CreatedAt: now,
		UpdatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}
	if _, _, err := a.ChunkedCreate(u, types.ChunkedQuota{}); err != nil {
		t.Fatal(err)
	}

	// Other user gets ErrNotFound.
	if _, err := a.ChunkedGet(u.Id, other); !errors.Is(err, types.ErrNotFound) {
		t.Fatalf("other user get want ErrNotFound, got %v", err)
	}

	// Put chunk 0 and chunk 2 (leave chunk 1 missing).
	p0 := &types.ChunkPart{UploadId: u.Id, ChunkIdx: 0, Size: 512, SHA256: testSHA("c0"), CreatedAt: now}
	got, dup, err := a.ChunkedPutPart(u.Id, uid, p0, now.Add(2*time.Hour))
	if err != nil || dup || !slices.Equal(got.Received, []int{0}) {
		t.Fatalf("put part 0: got=%+v dup=%v err=%v", got, dup, err)
	}

	// Duplicate chunk 0 with same sha256 -> OK, dup=true.
	got, dup, err = a.ChunkedPutPart(u.Id, uid, p0, now.Add(2*time.Hour))
	if err != nil || !dup {
		t.Fatalf("dup part 0: dup=%v err=%v", dup, err)
	}

	// Conflicting chunk 0 with different sha256 -> ErrChunkedConflict.
	p0Bad := &types.ChunkPart{UploadId: u.Id, ChunkIdx: 0, Size: 512, SHA256: testSHA("c0-diff"), CreatedAt: now}
	if _, _, err := a.ChunkedPutPart(u.Id, uid, p0Bad, now.Add(2*time.Hour)); !errors.Is(err, types.ErrChunkedConflict) {
		t.Fatalf("conflict part 0 want ErrChunkedConflict, got %v", err)
	}

	// Put chunk 2.
	p2 := &types.ChunkPart{UploadId: u.Id, ChunkIdx: 2, Size: 476, SHA256: testSHA("c2"), CreatedAt: now}
	if _, _, err := a.ChunkedPutPart(u.Id, uid, p2, now.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}

	// ClaimMerge with chunk 1 missing -> returns Missing=[1].
	claim, err := a.ChunkedClaimMerge(u.Id, uid, time.Minute)
	if err != nil || claim.Claimed || !slices.Equal(claim.Missing, []int{1}) {
		t.Fatalf("missing claim: %+v err=%v", claim, err)
	}

	// Put chunk 1.
	p1 := &types.ChunkPart{UploadId: u.Id, ChunkIdx: 1, Size: 512, SHA256: testSHA("c1"), CreatedAt: now}
	if _, _, err := a.ChunkedPutPart(u.Id, uid, p1, now.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}

	// 20 concurrent ClaimMerge calls: exactly 1 claims, 19 see InProgress.
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan *types.ChunkedClaimResult, 20)
	for range 20 {
		wg.Go(func() {
			<-start
			r, err := a.ChunkedClaimMerge(u.Id, uid, time.Minute)
			if err != nil {
				t.Error(err)
				return
			}
			results <- r
		})
	}
	close(start)
	wg.Wait()
	close(results)

	claimed, inProgress := 0, 0
	var epoch int
	for r := range results {
		if r.Claimed {
			claimed++
			epoch = r.Upload.MergeEpoch
		} else if r.InProgress {
			inProgress++
		}
	}
	if claimed != 1 || inProgress != 19 || epoch != 1 {
		t.Fatalf("claimed=%d inProgress=%d epoch=%d; want 1, 19, 1", claimed, inProgress, epoch)
	}

	// FinishMerge atomically completes fileuploads and chunkuploads.
	fdef := &types.FileDef{
		ObjHeader: types.ObjHeader{Id: store.EncodeUid(3001).String(), CreatedAt: now, UpdatedAt: now},
		User:      uid.String(),
		Status:    types.UploadStarted,
		MimeType:  "application/octet-stream",
		Size:      1500,
		Location:  "/tmp/test-merged",
		ETag:      "etag1",
	}
	if err := a.FileStartUpload(fdef); err != nil {
		t.Fatal(err)
	}
	done, err := a.ChunkedFinishMerge(u.Id, epoch, fdef, "/v0/file/s/"+fdef.Id+".bin")
	if err != nil || done.State != types.ChunkedStateCompleted || done.FileURL != "/v0/file/s/"+fdef.Id+".bin" {
		t.Fatalf("finish merge: %+v err=%v", done, err)
	}

	// Subsequent ClaimMerge returns AlreadyCompleted with same URL.
	again, err := a.ChunkedClaimMerge(u.Id, uid, time.Minute)
	if err != nil || !again.AlreadyCompleted || again.Upload.FileURL != done.FileURL {
		t.Fatalf("repeat claim: %+v err=%v", again, err)
	}

	// Cancel after completed -> 409 conflict.
	if _, err := a.ChunkedCancel(u.Id, uid); !errors.Is(err, types.ErrChunkedConflict) {
		t.Fatalf("cancel completed want ErrChunkedConflict, got %v", err)
	}
}

func TestChunkedMergeRecoveryFencingAndGC(t *testing.T) {
	a := messageDB(t)
	uid := store.EncodeUid(1)
	now := types.TimeNow()

	u := &types.ChunkedUpload{
		Id:        store.EncodeUid(4001).String(),
		UserId:    uid,
		ClientKey: "uuid-recover",
		Topic:     "grpRetry",
		Name:      "rec.bin",
		MimeType:  "application/octet-stream",
		Size:      10,
		ChunkSize: 10,
		Chunks:    1,
		SHA256:    testSHA("0123456789"),
		State:     types.ChunkedStateUploading,
		CreatedAt: now,
		UpdatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}
	if _, _, err := a.ChunkedCreate(u, types.ChunkedQuota{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.ChunkedPutPart(u.Id, uid, &types.ChunkPart{
		UploadId: u.Id, ChunkIdx: 0, Size: 10, SHA256: testSHA("0123456789"), CreatedAt: now,
	}, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	// Claim with short lease, then simulate crash -> lease expires -> takeover increments epoch.
	c1, err := a.ChunkedClaimMerge(u.Id, uid, 50*time.Millisecond)
	if err != nil || !c1.Claimed || c1.Upload.MergeEpoch != 1 {
		t.Fatalf("c1: %+v err=%v", c1, err)
	}
	time.Sleep(100 * time.Millisecond)

	c2, err := a.ChunkedClaimMerge(u.Id, uid, time.Minute)
	if err != nil || !c2.Claimed || c2.Upload.MergeEpoch != 2 {
		t.Fatalf("c2 takeover: %+v err=%v", c2, err)
	}

	// Zombie worker with epoch=1 must be rejected by fencing check!
	zombieFd := &types.FileDef{
		ObjHeader: types.ObjHeader{Id: store.EncodeUid(4002).String(), CreatedAt: now, UpdatedAt: now},
		User:      uid.String(),
		Status:    types.UploadStarted,
		MimeType:  "application/octet-stream",
		Size:      10,
		Location:  "/tmp/zombie",
		ETag:      "z",
	}
	if err := a.FileStartUpload(zombieFd); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ChunkedFinishMerge(u.Id, 1, zombieFd, "/v0/file/s/zombie"); !errors.Is(err, types.ErrChunkedMergeFenceLost) {
		t.Fatalf("zombie finish want ErrChunkedMergeFenceLost, got %v", err)
	}

	// ReleaseMerge on epoch=2 reverts back to uploading.
	if err := a.ChunkedReleaseMerge(u.Id, 2); err != nil {
		t.Fatal(err)
	}
	got, err := a.ChunkedGet(u.Id, uid)
	if err != nil || got.State != types.ChunkedStateUploading {
		t.Fatalf("after release: %+v err=%v", got, err)
	}

	// GC marks expired uploading session as expired.
	uExp := &types.ChunkedUpload{
		Id:        store.EncodeUid(4003).String(),
		UserId:    uid,
		ClientKey: "uuid-expired",
		Topic:     "grpRetry",
		Name:      "exp.bin",
		MimeType:  "application/octet-stream",
		Size:      10,
		ChunkSize: 10,
		Chunks:    1,
		SHA256:    testSHA("exp"),
		State:     types.ChunkedStateUploading,
		CreatedAt: now.Add(-2 * time.Hour),
		UpdatedAt: now.Add(-2 * time.Hour),
		ExpiresAt: now.Add(-time.Minute),
	}
	if _, _, err := a.ChunkedCreate(uExp, types.ChunkedQuota{}); err != nil {
		t.Fatal(err)
	}
	gcRes, err := a.ChunkedGC(types.TimeNow(), 24*time.Hour, 100)
	if err != nil || gcRes.ExpiredCount < 1 || !slices.Contains(gcRes.CleanupDirIDs, uExp.Id) {
		t.Fatalf("gc: %+v err=%v", gcRes, err)
	}
	expGot, err := a.ChunkedGet(uExp.Id, uid)
	if err != nil || expGot.State != types.ChunkedStateExpired {
		t.Fatalf("expired state: %+v err=%v", expGot, err)
	}
	_ = fmt.Sprint(expGot)
}
