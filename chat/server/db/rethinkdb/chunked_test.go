//go:build rethinkdb
// +build rethinkdb

package rethinkdb

import (
	"errors"
	"testing"
	"time"

	t "github.com/tinode/chat/server/store/types"
)

func TestChunkedUnsupported(t2 *testing.T) {
	a := &adapter{}
	if _, err := a.CanWriteTopic(1, "grp1"); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("CanWriteTopic: %v", err)
	}
	if _, _, err := a.ChunkedCreate(&t.ChunkedUpload{}, t.ChunkedQuota{}); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedCreate: %v", err)
	}
	if _, err := a.ChunkedGet("id", 1); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedGet: %v", err)
	}
	if _, _, err := a.ChunkedPutPart("id", 1, &t.ChunkPart{}, time.Now()); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedPutPart: %v", err)
	}
	if _, err := a.ChunkedClaimMerge("id", 1, time.Minute); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedClaimMerge: %v", err)
	}
	if err := a.ChunkedRenewMerge("id", 1, time.Minute); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedRenewMerge: %v", err)
	}
	if _, err := a.ChunkedFinishMerge("id", 1, &t.FileDef{}, "/v0/file/s/x"); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedFinishMerge: %v", err)
	}
	if err := a.ChunkedReleaseMerge("id", 1); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedReleaseMerge: %v", err)
	}
	if err := a.ChunkedFailMerge("id", 1); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedFailMerge: %v", err)
	}
	if _, err := a.ChunkedCancel("id", 1); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedCancel: %v", err)
	}
	if _, err := a.ChunkedGC(time.Now(), time.Hour, 10); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedGC: %v", err)
	}
	if _, _, err := a.ChunkedInspectSession("id"); !errors.Is(err, t.ErrUnsupported) {
		t2.Fatalf("ChunkedInspectSession: %v", err)
	}
}
