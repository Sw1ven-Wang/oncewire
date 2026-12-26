//go:build rethinkdb
// +build rethinkdb

package rethinkdb

import (
	"time"

	t "github.com/tinode/chat/server/store/types"
)

func (*adapter) CanWriteTopic(t.Uid, string) (bool, error) {
	return false, t.ErrUnsupported
}

func (*adapter) ChunkedCreate(*t.ChunkedUpload, t.ChunkedQuota) (*t.ChunkedUpload, bool, error) {
	return nil, false, t.ErrUnsupported
}

func (*adapter) ChunkedGet(string, t.Uid) (*t.ChunkedUpload, error) {
	return nil, t.ErrUnsupported
}

func (*adapter) ChunkedPutPart(string, t.Uid, *t.ChunkPart, time.Time) (*t.ChunkedUpload, bool, error) {
	return nil, false, t.ErrUnsupported
}

func (*adapter) ChunkedClaimMerge(string, t.Uid, time.Duration) (*t.ChunkedClaimResult, error) {
	return nil, t.ErrUnsupported
}

func (*adapter) ChunkedRenewMerge(string, int, time.Duration) error {
	return t.ErrUnsupported
}

func (*adapter) ChunkedFinishMerge(string, int, *t.FileDef, string) (*t.ChunkedUpload, error) {
	return nil, t.ErrUnsupported
}

func (*adapter) ChunkedReleaseMerge(string, int) error {
	return t.ErrUnsupported
}

func (*adapter) ChunkedFailMerge(string, int) error {
	return t.ErrUnsupported
}

func (*adapter) ChunkedDropPart(string, int, int) error {
	return t.ErrUnsupported
}

func (*adapter) ChunkedCancel(string, t.Uid) (*t.ChunkedUpload, error) {
	return nil, t.ErrUnsupported
}

func (*adapter) ChunkedGC(time.Time, time.Duration, int) (*t.ChunkedGCResult, error) {
	return nil, t.ErrUnsupported
}

func (*adapter) ChunkedInspectSession(string) (*t.ChunkedUpload, []t.ChunkPart, error) {
	return nil, nil, t.ErrUnsupported
}
