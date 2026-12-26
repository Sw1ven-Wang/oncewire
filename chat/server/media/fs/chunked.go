package fs

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/tinode/chat/server/media"
	"github.com/tinode/chat/server/store/types"
)

const (
	chunkedDirName   = ".chunked"
	chunkFileMode    = 0640
	chunkCopyBufSize = 32 * 1024
	mergeCopyBufSize = 64 * 1024
)

var (
	validUploadIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	validSHA256Re   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	chunkedMethods  = []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodOptions}
)

var _ media.ChunkedHandler = (*fshandler)(nil)

func (fh *fshandler) ChunkedCORSHeaders(method string, reqHeader http.Header) (http.Header, int) {
	return media.CORSHandlerWithMethods(method, reqHeader, fh.corsOrigins, chunkedMethods)
}

func (fh *fshandler) stagingRoot() string {
	return filepath.Join(fh.FileUploadDirectory, chunkedDirName)
}

func (fh *fshandler) sessionDir(uploadID string) (string, error) {
	if !validUploadIDRe.MatchString(uploadID) {
		return "", types.ErrMalformed
	}
	return filepath.Join(fh.stagingRoot(), uploadID), nil
}

func chunkFileName(chunkIdx int, sha256Hex string) (string, error) {
	if chunkIdx < 0 || !validSHA256Re.MatchString(sha256Hex) {
		return "", types.ErrMalformed
	}
	return fmt.Sprintf("chunk.%d.%s", chunkIdx, sha256Hex), nil
}

func randomHex8() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (fh *fshandler) fileServeURL(fdef *types.FileDef) string {
	fname := fdef.Id
	ext, _ := mime.ExtensionsByType(fdef.MimeType)
	if len(ext) > 0 {
		fname += ext[0]
	}
	return fh.ServeURL + fname
}

// WriteChunk streams a chunk to a temp file, validates exact size and SHA-256,
// and atomically renames it to its content-addressed path.
func (fh *fshandler) WriteChunk(uploadID string, chunkIdx int, expectedSize, maxChunkSize int64, expectedSHA256 string, r io.Reader) (string, error) {
	dir, err := fh.sessionDir(uploadID)
	if err != nil {
		return "", err
	}
	if chunkIdx < 0 || expectedSize <= 0 || maxChunkSize <= 0 || !validSHA256Re.MatchString(expectedSHA256) {
		return "", types.ErrMalformed
	}
	if err := os.MkdirAll(dir, uploadDirMode); err != nil {
		return "", err
	}

	tmpPath := filepath.Join(dir, fmt.Sprintf("part.%d.%s.tmp", chunkIdx, randomHex8()))
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, chunkFileMode)
	if err != nil {
		return "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	buf := make([]byte, chunkCopyBufSize)
	written, err := io.CopyBuffer(io.MultiWriter(tmpFile, hasher), io.LimitReader(r, maxChunkSize+1), buf)
	closeErr := tmpFile.Close()
	if err != nil {
		return "", err
	}
	if closeErr != nil {
		return "", closeErr
	}
	if written > maxChunkSize {
		return "", &http.MaxBytesError{Limit: maxChunkSize}
	}
	if written != expectedSize {
		return "", media.ErrChunkInvalid
	}
	gotSHA := hex.EncodeToString(hasher.Sum(nil))
	if gotSHA != expectedSHA256 {
		return "", media.ErrChunkInvalid
	}

	finalName, err := chunkFileName(chunkIdx, gotSHA)
	if err != nil {
		return "", err
	}
	finalPath := filepath.Join(dir, finalName)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", err
	}
	cleanup = false
	return gotSHA, nil
}

// RemoveChunkFile removes a specific content-addressed chunk file.
func (fh *fshandler) RemoveChunkFile(uploadID string, chunkIdx int, sha256Hex string) error {
	dir, err := fh.sessionDir(uploadID)
	if err != nil {
		return err
	}
	fname, err := chunkFileName(chunkIdx, sha256Hex)
	if err != nil {
		return err
	}
	return os.Remove(filepath.Join(dir, fname))
}

// headCaptureWriter records up to the first 512 bytes written through it.
type headCaptureWriter struct {
	buf []byte
}

func (w *headCaptureWriter) Write(p []byte) (int, error) {
	if rem := cap(w.buf) - len(w.buf); rem > 0 {
		if len(p) < rem {
			rem = len(p)
		}
		w.buf = append(w.buf, p[:rem]...)
	}
	return len(p), nil
}

// MergeChunks streams all committed chunks into a temporary merged file using a 64 KiB buffer,
// verifies total size and SHA-256, and returns the temp file path and sniffed first 512 bytes.
func (fh *fshandler) MergeChunks(uploadID string, mergeEpoch int, parts []types.ChunkPart, expectedSize int64, expectedSHA256 string, onProgress func() error) (string, []byte, error) {
	dir, err := fh.sessionDir(uploadID)
	if err != nil {
		return "", nil, err
	}
	if !validSHA256Re.MatchString(expectedSHA256) {
		return "", nil, types.ErrMalformed
	}

	// Lost chunks are reported below even if the directory is gone with them.
	if err := os.MkdirAll(dir, uploadDirMode); err != nil {
		return "", nil, err
	}
	tmpPath := filepath.Join(dir, fmt.Sprintf("merge.%d.%s.tmp", mergeEpoch, randomHex8()))
	outFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, chunkFileMode)
	if err != nil {
		return "", nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = outFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	headCap := &headCaptureWriter{buf: make([]byte, 0, 512)}
	dst := io.MultiWriter(outFile, hasher, headCap)
	buf := make([]byte, mergeCopyBufSize)

	var total int64
	for _, part := range parts {
		if onProgress != nil {
			if err := onProgress(); err != nil {
				return "", nil, err
			}
		}
		fname, err := chunkFileName(part.ChunkIdx, part.SHA256)
		if err != nil {
			return "", nil, err
		}
		f, err := os.Open(filepath.Join(dir, fname))
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, &media.ChunkLostError{Index: part.ChunkIdx}
		}
		if err != nil {
			return "", nil, err
		}
		n, copyErr := io.CopyBuffer(dst, f, buf)
		closeErr := f.Close()
		if copyErr != nil {
			return "", nil, copyErr
		}
		if closeErr != nil {
			return "", nil, closeErr
		}
		if n != part.Size {
			return "", nil, &media.ChunkLostError{Index: part.ChunkIdx}
		}
		total += n
	}

	// The chunks are deleted afterwards.
	if err := outFile.Sync(); err != nil {
		return "", nil, err
	}
	if err := outFile.Close(); err != nil {
		return "", nil, err
	}
	if total != expectedSize {
		return "", nil, media.ErrChunkChecksumMismatch
	}
	gotSHA := hex.EncodeToString(hasher.Sum(nil))
	if gotSHA != expectedSHA256 {
		return "", nil, media.ErrChunkChecksumMismatch
	}

	cleanup = false
	return tmpPath, headCap.buf, nil
}

// FinalizeMerged populates fdef Location/ETag, invokes startUpload, and atomically moves tmpPath into upload_dir.
func (fh *fshandler) FinalizeMerged(tmpPath string, fdef *types.FileDef, startUpload func(*types.FileDef) error) (string, error) {
	location := filepath.Join(fh.FileUploadDirectory, fdef.Uid().String32())
	fdef.Location = location
	fdef.ETag = etagFromPath(location)

	if startUpload != nil {
		if err := startUpload(fdef); err != nil {
			_ = os.Remove(tmpPath)
			return "", err
		}
	}
	if err := os.Rename(tmpPath, location); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return fh.fileServeURL(fdef), nil
}

// RemoveStagingDir deletes the staging directory for uploadID.
func (fh *fshandler) RemoveStagingDir(uploadID string) error {
	dir, err := fh.sessionDir(uploadID)
	if err != nil {
		return err
	}
	return os.RemoveAll(dir)
}

// ListStagingDirs lists upload IDs present in the staging directory.
func (fh *fshandler) ListStagingDirs() ([]string, error) {
	entries, err := os.ReadDir(fh.stagingRoot())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var ids []string
	for _, e := range entries {
		if e.IsDir() && validUploadIDRe.MatchString(e.Name()) {
			ids = append(ids, e.Name())
		}
	}
	return ids, nil
}

// CleanSessionOrphans deletes stale temp files and unreferenced chunk files inside an active session directory.
func (fh *fshandler) CleanSessionOrphans(uploadID string, activeEpoch int, validParts map[int]string, minAge time.Duration) error {
	dir, err := fh.sessionDir(uploadID)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	cutoff := time.Now().Add(-minAge)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		fullPath := filepath.Join(dir, name)
		info, err := e.Info()
		if err != nil {
			continue
		}
		switch {
		case strings.HasPrefix(name, "merge.") && strings.HasSuffix(name, ".tmp"):
			parts := strings.Split(name, ".")
			staleEpoch := false
			if len(parts) >= 4 {
				if ep, err := strconv.Atoi(parts[1]); err == nil && ep < activeEpoch {
					staleEpoch = true
				}
			}
			if staleEpoch || info.ModTime().Before(cutoff) {
				_ = os.Remove(fullPath)
			}
		case strings.HasPrefix(name, "part.") && strings.HasSuffix(name, ".tmp"):
			if info.ModTime().Before(cutoff) {
				_ = os.Remove(fullPath)
			}
		case strings.HasPrefix(name, "chunk."):
			parts := strings.Split(name, ".")
			if len(parts) == 3 {
				if idx, err := strconv.Atoi(parts[1]); err == nil {
					if validParts[idx] == parts[2] {
						continue
					}
				}
			}
			if info.ModTime().Before(cutoff) {
				_ = os.Remove(fullPath)
			}
		}
	}
	return nil
}
