package types

import "time"

// Chunked upload session states persisted in the database.
const (
	ChunkedStateUploading = "uploading"
	ChunkedStateMerging   = "merging"
	ChunkedStateCompleted = "completed"
	ChunkedStateCancelled = "cancelled"
	ChunkedStateFailed    = "failed"
	ChunkedStateExpired   = "expired"
)

// Store errors specific to chunked upload state transitions.
const (
	ErrChunkedConflict       = StoreError("chunked conflict")
	ErrChunkedExpired        = StoreError("chunked expired")
	ErrChunkedQuotaExceeded  = StoreError("chunked quota exceeded")
	ErrChunkedMergeFenceLost = StoreError("chunked merge fence lost")
)

// ChunkedUpload represents a resumable chunked file upload session.
type ChunkedUpload struct {
	Id         string
	UserId     Uid
	ClientKey  string
	Topic      string
	Name       string
	MimeType   string
	Size       int64
	ChunkSize  int64
	Chunks     int
	SHA256     string
	State      string
	FileId     Uid
	FileURL    string
	MergeEpoch int
	MergeUntil time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
	ExpiresAt  time.Time
	Received   []int
}

// ChunkPart represents one committed chunk of a ChunkedUpload.
type ChunkPart struct {
	UploadId  string
	ChunkIdx  int
	Size      int64
	SHA256    string
	CreatedAt time.Time
}

// ChunkedQuota defines per-account limits for unfinished chunked upload sessions.
type ChunkedQuota struct {
	MaxSessionsPerUser int
	MaxBytesPerUser    int64
}

// ChunkedClaimResult describes the outcome of attempting to claim a session for merging.
type ChunkedClaimResult struct {
	Upload           *ChunkedUpload
	Claimed          bool
	AlreadyCompleted bool
	InProgress       bool
	Missing          []int
	Parts            []ChunkPart
}

// ChunkedGCResult summarizes one database GC pass for chunked upload sessions.
type ChunkedGCResult struct {
	CleanupDirIDs []string
	ExpiredCount  int
	PrunedRows    int
}
