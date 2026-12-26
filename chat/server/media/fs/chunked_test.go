package fs

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tinode/chat/server/media"
	"github.com/tinode/chat/server/store/types"
)

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func TestFSChunkedWriteMergeFinalizeAndOrphans(t *testing.T) {
	dir := t.TempDir()
	fh := &fshandler{}
	if err := fh.Init(`{"upload_dir":"` + filepath.ToSlash(dir) + `"}`); err != nil {
		t.Fatal(err)
	}

	c0 := bytes.Repeat([]byte("A"), 1024)
	c1 := bytes.Repeat([]byte("B"), 777)
	whole := append(append([]byte(nil), c0...), c1...)
	uploadID := "upload00001"

	// Oversized chunk -> MaxBytesError
	_, err := fh.WriteChunk(uploadID, 0, 1024, 1024, sha256Hex(c0), bytes.NewReader(append(append([]byte(nil), c0...), 'X')))
	var maxErr *http.MaxBytesError
	if !errors.As(err, &maxErr) {
		t.Fatalf("oversized want MaxBytesError, got %v", err)
	}

	// Wrong length -> ErrChunkInvalid
	if _, err := fh.WriteChunk(uploadID, 0, 1024, 1024, sha256Hex(c0), bytes.NewReader(c0[:500])); !errors.Is(err, media.ErrChunkInvalid) {
		t.Fatalf("short chunk want ErrChunkInvalid, got %v", err)
	}

	// Wrong checksum -> ErrChunkInvalid
	if _, err := fh.WriteChunk(uploadID, 0, 1024, 1024, sha256Hex(c1), bytes.NewReader(c0)); !errors.Is(err, media.ErrChunkInvalid) {
		t.Fatalf("bad sha want ErrChunkInvalid, got %v", err)
	}

	// Valid chunks
	h0, err := fh.WriteChunk(uploadID, 0, int64(len(c0)), 1024, sha256Hex(c0), bytes.NewReader(c0))
	if err != nil || h0 != sha256Hex(c0) {
		t.Fatalf("write c0: %s %v", h0, err)
	}
	h1, err := fh.WriteChunk(uploadID, 1, int64(len(c1)), 1024, sha256Hex(c1), bytes.NewReader(c1))
	if err != nil || h1 != sha256Hex(c1) {
		t.Fatalf("write c1: %s %v", h1, err)
	}

	parts := []types.ChunkPart{
		{UploadId: uploadID, ChunkIdx: 0, Size: int64(len(c0)), SHA256: h0},
		{UploadId: uploadID, ChunkIdx: 1, Size: int64(len(c1)), SHA256: h1},
	}

	// Whole-file hash mismatch -> ErrChunkChecksumMismatch and temp file cleaned up.
	if _, _, err := fh.MergeChunks(uploadID, 1, parts, int64(len(whole)), sha256Hex([]byte("wrong")), nil); !errors.Is(err, media.ErrChunkChecksumMismatch) {
		t.Fatalf("whole hash mismatch want ErrChunkChecksumMismatch, got %v", err)
	}

	// Valid merge
	progressCalls := 0
	tmpPath, head, err := fh.MergeChunks(uploadID, 2, parts, int64(len(whole)), sha256Hex(whole), func() error {
		progressCalls++
		return nil
	})
	if err != nil || progressCalls != 2 || len(head) != 512 || !bytes.Equal(head, c0[:512]) {
		t.Fatalf("merge: err=%v calls=%d headLen=%d", err, progressCalls, len(head))
	}

	// FinalizeMerged moves file into upload_dir.
	fdef := &types.FileDef{
		ObjHeader: types.ObjHeader{Id: types.Uid(999).String()},
		MimeType:  "text/plain; charset=utf-8",
		Size:      int64(len(whole)),
	}
	started := false
	url, err := fh.FinalizeMerged(tmpPath, fdef, func(fd *types.FileDef) error {
		started = true
		if fd.Location == "" || fd.ETag == "" {
			t.Fatalf("location/etag not populated: %+v", fd)
		}
		return nil
	})
	if err != nil || !started || url == "" {
		t.Fatalf("finalize: url=%q started=%v err=%v", url, started, err)
	}
	gotBytes, err := os.ReadFile(fdef.Location)
	if err != nil || !bytes.Equal(gotBytes, whole) {
		t.Fatalf("merged content mismatch: err=%v len=%d", err, len(gotBytes))
	}

	// Orphan cleanup removes stale merge/part tmp and unreferenced chunk files, keeps valid parts.
	sdir, _ := fh.sessionDir(uploadID)
	staleMerge := filepath.Join(sdir, "merge.1.deadbeef.tmp")
	stalePart := filepath.Join(sdir, "part.0.deadbeef.tmp")
	unrefChunk := filepath.Join(sdir, "chunk.0."+sha256Hex([]byte("stale")))
	for _, p := range []string{staleMerge, stalePart, unrefChunk} {
		if err := os.WriteFile(p, []byte("x"), 0640); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-10 * time.Minute)
		_ = os.Chtimes(p, old, old)
	}
	if err := fh.CleanSessionOrphans(uploadID, 2, map[int]string{0: h0, 1: h1}, time.Minute); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{staleMerge, stalePart, unrefChunk} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("orphan not removed: %s", p)
		}
	}
	if _, err := os.Stat(filepath.Join(sdir, "chunk.0."+h0)); err != nil {
		t.Fatalf("valid chunk removed: %v", err)
	}

	// Path traversal rejected
	if _, err := fh.WriteChunk("../escape", 0, 1, 10, sha256Hex([]byte("a")), bytes.NewReader([]byte("a"))); !errors.Is(err, types.ErrMalformed) {
		t.Fatalf("path traversal not rejected: %v", err)
	}

	// RemoveStagingDir deletes everything.
	if err := fh.RemoveStagingDir(uploadID); err != nil {
		t.Fatal(err)
	}
	dirs, err := fh.ListStagingDirs()
	if err != nil || len(dirs) != 0 {
		t.Fatalf("dirs after remove: %v %v", dirs, err)
	}
}
