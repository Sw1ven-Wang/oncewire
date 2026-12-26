package store

import (
	"time"

	"github.com/tinode/chat/server/store/types"
)

// ChunkedPersistenceInterface defines persistence operations for resumable chunked uploads.
type ChunkedPersistenceInterface interface {
	CanWriteTopic(uid types.Uid, topic string) (bool, error)
	Create(u *types.ChunkedUpload, quota types.ChunkedQuota) (*types.ChunkedUpload, bool, error)
	Get(id string, uid types.Uid) (*types.ChunkedUpload, error)
	PutPart(id string, uid types.Uid, part *types.ChunkPart, newExpiresAt time.Time) (*types.ChunkedUpload, bool, error)
	ClaimMerge(id string, uid types.Uid, leaseDuration time.Duration) (*types.ChunkedClaimResult, error)
	RenewMerge(id string, epoch int, leaseDuration time.Duration) error
	FinishMerge(id string, epoch int, fd *types.FileDef, fileURL string) (*types.ChunkedUpload, error)
	ReleaseMerge(id string, epoch int) error
	FailMerge(id string, epoch int) error
	DropPart(id string, epoch, chunkIdx int) error
	Cancel(id string, uid types.Uid) (*types.ChunkedUpload, error)
	GC(now time.Time, rowRetention time.Duration, limit int) (*types.ChunkedGCResult, error)
	InspectSession(id string) (*types.ChunkedUpload, []types.ChunkPart, error)
}

type chunkedMapper struct{}

// Chunked is the singleton exposing chunked upload persistence operations.
var Chunked ChunkedPersistenceInterface = chunkedMapper{}

func (chunkedMapper) CanWriteTopic(uid types.Uid, topic string) (bool, error) {
	if adp == nil {
		return false, types.ErrUnsupported
	}
	return adp.CanWriteTopic(uid, topic)
}

func (chunkedMapper) Create(u *types.ChunkedUpload, quota types.ChunkedQuota) (*types.ChunkedUpload, bool, error) {
	if adp == nil {
		return nil, false, types.ErrUnsupported
	}
	return adp.ChunkedCreate(u, quota)
}

func (chunkedMapper) Get(id string, uid types.Uid) (*types.ChunkedUpload, error) {
	if adp == nil {
		return nil, types.ErrUnsupported
	}
	return adp.ChunkedGet(id, uid)
}

func (chunkedMapper) PutPart(id string, uid types.Uid, part *types.ChunkPart, newExpiresAt time.Time) (*types.ChunkedUpload, bool, error) {
	if adp == nil {
		return nil, false, types.ErrUnsupported
	}
	return adp.ChunkedPutPart(id, uid, part, newExpiresAt)
}

func (chunkedMapper) ClaimMerge(id string, uid types.Uid, leaseDuration time.Duration) (*types.ChunkedClaimResult, error) {
	if adp == nil {
		return nil, types.ErrUnsupported
	}
	return adp.ChunkedClaimMerge(id, uid, leaseDuration)
}

func (chunkedMapper) RenewMerge(id string, epoch int, leaseDuration time.Duration) error {
	if adp == nil {
		return types.ErrUnsupported
	}
	return adp.ChunkedRenewMerge(id, epoch, leaseDuration)
}

func (chunkedMapper) FinishMerge(id string, epoch int, fd *types.FileDef, fileURL string) (*types.ChunkedUpload, error) {
	if adp == nil {
		return nil, types.ErrUnsupported
	}
	return adp.ChunkedFinishMerge(id, epoch, fd, fileURL)
}

func (chunkedMapper) ReleaseMerge(id string, epoch int) error {
	if adp == nil {
		return types.ErrUnsupported
	}
	return adp.ChunkedReleaseMerge(id, epoch)
}

func (chunkedMapper) FailMerge(id string, epoch int) error {
	if adp == nil {
		return types.ErrUnsupported
	}
	return adp.ChunkedFailMerge(id, epoch)
}

func (chunkedMapper) DropPart(id string, epoch, chunkIdx int) error {
	if adp == nil {
		return types.ErrUnsupported
	}
	return adp.ChunkedDropPart(id, epoch, chunkIdx)
}

func (chunkedMapper) Cancel(id string, uid types.Uid) (*types.ChunkedUpload, error) {
	if adp == nil {
		return nil, types.ErrUnsupported
	}
	return adp.ChunkedCancel(id, uid)
}

func (chunkedMapper) GC(now time.Time, rowRetention time.Duration, limit int) (*types.ChunkedGCResult, error) {
	if adp == nil {
		return nil, types.ErrUnsupported
	}
	return adp.ChunkedGC(now, rowRetention, limit)
}

func (chunkedMapper) InspectSession(id string) (*types.ChunkedUpload, []types.ChunkPart, error) {
	if adp == nil {
		return nil, nil, types.ErrUnsupported
	}
	return adp.ChunkedInspectSession(id)
}
