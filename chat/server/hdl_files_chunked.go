package main

import (
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/media"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

const (
	defaultChunkedMaxSize             int64 = 64 << 20 // 64 MiB
	defaultChunkedChunkSize           int64 = 4 << 20  // 4 MiB
	defaultChunkedSessionTTLSec       int   = 86400    // 24 hours
	defaultChunkedMaxSessionsPerUser  int   = 8
	defaultChunkedMaxBytesPerUser     int64 = 256 << 20 // 256 MiB
	defaultChunkedMaxConcurrentChunks int   = 32
	// The web client sends three at a time.
	maxChunksPerUser = 4
	// Below this rate (64 KiB/s) a client may not keep a slot.
	chunkMinRate                            = 64 << 10
	defaultChunkedMaxConcurrentMerges int   = 2
	defaultChunkedMergeLeaseSec       int   = 60
	defaultChunkedGcPeriodSec         int   = 60
	defaultChunkedGcBlockSize         int   = 100
	chunkedCreateBodyLimit            int64 = 16 * 1024
	chunkedPrefix                           = "/v0/file/chunked/"
)

var (
	chunkedSHA256Re    = regexp.MustCompile(`^[0-9a-f]{64}$`)
	chunkedClientKeyRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	chunkedSessionIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// chunkedMediaConfig holds media.chunked configuration from tinode.conf.
type chunkedMediaConfig struct {
	MaxSize             int64 `json:"max_size"`
	ChunkSize           int64 `json:"chunk_size"`
	SessionTTL          int   `json:"session_ttl"`
	MaxSessionsPerUser  int   `json:"max_sessions_per_user"`
	MaxBytesPerUser     int64 `json:"max_bytes_per_user"`
	MaxConcurrentChunks int   `json:"max_concurrent_chunks"`
	MaxConcurrentMerges int   `json:"max_concurrent_merges"`
	MergeLeaseSeconds   int   `json:"merge_lease_seconds"`
	GcPeriod            int   `json:"gc_period"`
	GcBlockSize         int   `json:"gc_block_size"`
}

// chunkedUploadManager holds runtime settings and per-node concurrency bounds.
// All cross-request / cross-node coordination is handled via MySQL state transitions.
type chunkedUploadManager struct {
	maxSize      int64
	chunkSize    int64
	sessionTTL   time.Duration
	rowRetention time.Duration
	quota        types.ChunkedQuota
	mergeLease   time.Duration
	chunkSem     chan struct{}
	mergeSem     chan struct{}
	userLock     sync.Mutex
	userChunks   map[types.Uid]int
	// Time to receive a chunk in addition to its share by chunkMinRate.
	chunkGrace time.Duration

	// Optional test hook invoked after MergeChunks succeeds and before FinalizeMerged.
	testBeforeFinalize func() error
}

func newChunkedUploadManager(cfg *chunkedMediaConfig) *chunkedUploadManager {
	c := chunkedMediaConfig{}
	if cfg != nil {
		c = *cfg
	}
	if c.MaxSize <= 0 {
		c.MaxSize = defaultChunkedMaxSize
	}
	if c.ChunkSize <= 0 {
		c.ChunkSize = defaultChunkedChunkSize
	}
	if c.ChunkSize > c.MaxSize {
		c.ChunkSize = c.MaxSize
	}
	if c.SessionTTL <= 0 {
		c.SessionTTL = defaultChunkedSessionTTLSec
	}
	if c.MaxSessionsPerUser <= 0 {
		c.MaxSessionsPerUser = defaultChunkedMaxSessionsPerUser
	}
	if c.MaxBytesPerUser <= 0 {
		c.MaxBytesPerUser = defaultChunkedMaxBytesPerUser
	}
	if c.MaxConcurrentChunks <= 0 {
		c.MaxConcurrentChunks = defaultChunkedMaxConcurrentChunks
	}
	if c.MaxConcurrentMerges <= 0 {
		c.MaxConcurrentMerges = defaultChunkedMaxConcurrentMerges
	}
	if c.MergeLeaseSeconds <= 0 {
		c.MergeLeaseSeconds = defaultChunkedMergeLeaseSec
	}
	ttl := time.Duration(c.SessionTTL) * time.Second
	return &chunkedUploadManager{
		maxSize:      c.MaxSize,
		chunkSize:    c.ChunkSize,
		sessionTTL:   ttl,
		rowRetention: ttl,
		quota: types.ChunkedQuota{
			MaxSessionsPerUser: c.MaxSessionsPerUser,
			MaxBytesPerUser:    c.MaxBytesPerUser,
		},
		mergeLease: time.Duration(c.MergeLeaseSeconds) * time.Second,
		chunkSem:   make(chan struct{}, c.MaxConcurrentChunks),
		mergeSem:   make(chan struct{}, c.MaxConcurrentMerges),
		userChunks: make(map[types.Uid]int),
		chunkGrace: 30 * time.Second,
	}
}

func chunkedMaxFileSize() int64 {
	if globals.chunkedUploads == nil || globals.chunkedUploads.maxSize <= 0 {
		return 0
	}
	if store.Store == nil {
		return 0
	}
	if _, ok := store.Store.GetMediaHandler().(media.ChunkedHandler); !ok {
		return 0
	}
	return globals.chunkedUploads.maxSize
}

func chunkedCtrlResponse(code int, text string, ts time.Time, params any) *ServerComMessage {
	return &ServerComMessage{
		Ctrl: &MsgServerCtrl{
			Code:      code,
			Text:      text,
			Timestamp: ts,
			Params:    params,
		},
		Timestamp: ts,
	}
}

func writeChunkedJSON(wrt http.ResponseWriter, msg *ServerComMessage) {
	wrt.Header().Set("Content-Type", "application/json; charset=utf-8")
	wrt.WriteHeader(msg.Ctrl.Code)
	_ = json.NewEncoder(wrt).Encode(msg)
}

// getChunkedAPIKey extracts API key without invoking req.FormValue (preserving raw request bodies).
func getChunkedAPIKey(req *http.Request) string {
	if apikey := req.Header.Get("X-Tinode-APIKey"); apikey != "" {
		return apikey
	}
	if apikey := req.URL.Query().Get("apikey"); apikey != "" {
		return apikey
	}
	if c, err := req.Cookie("apikey"); err == nil {
		return c.Value
	}
	return ""
}

// getChunkedHttpAuth extracts auth credentials without invoking req.FormValue.
func getChunkedHttpAuth(req *http.Request) (method, secret string) {
	if parts := strings.SplitN(req.Header.Get("X-Tinode-Auth"), " ", 2); len(parts) == 2 {
		return parts[0], parts[1]
	}
	if parts := strings.SplitN(req.Header.Get("Authorization"), " ", 2); len(parts) == 2 {
		return parts[0], parts[1]
	}
	if method = req.URL.Query().Get("auth"); method != "" {
		secret = strings.NewReplacer("-", "+", "_", "/").Replace(req.URL.Query().Get("secret"))
		return method, secret
	}
	if mcookie, err := req.Cookie("auth"); err == nil {
		if scookie, err := req.Cookie("secret"); err == nil {
			return mcookie.Value, scookie.Value
		}
	}
	return "", ""
}

// resolveChunkedTopic maps a client topic identifier to its canonical DB topic name.
// Returns (canonical, statusCode) where statusCode is 0 on success, 400 on malformed, or 403 on forbidden.
func resolveChunkedTopic(uid types.Uid, raw string) (string, int) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 25 {
		return "", http.StatusBadRequest
	}
	switch raw {
	case "me", "fnd", "sys":
		return "", http.StatusForbidden
	case "slf":
		return uid.SlfName(), 0
	}
	if strings.HasPrefix(raw, "usr") {
		peer := types.ParseUserId(raw)
		if peer.IsZero() {
			return "", http.StatusBadRequest
		}
		if peer == uid {
			return "", http.StatusForbidden
		}
		return uid.P2PName(peer), 0
	}
	if strings.HasPrefix(raw, "chn") {
		return types.ChnToGrp(raw), 0
	}
	if strings.HasPrefix(raw, "slf") {
		if raw != uid.SlfName() {
			return "", http.StatusForbidden
		}
		return raw, 0
	}
	if strings.HasPrefix(raw, "grp") || strings.HasPrefix(raw, "p2p") {
		return raw, 0
	}
	return "", http.StatusBadRequest
}

func chunkedSessionParams(u *types.ChunkedUpload, now time.Time) map[string]any {
	state := u.State
	if state == types.ChunkedStateUploading && !u.ExpiresAt.After(now) {
		state = types.ChunkedStateExpired
	}
	received := u.Received
	if received == nil {
		received = []int{}
	}
	params := map[string]any{
		"id":         u.Id,
		"chunk_size": u.ChunkSize,
		"chunks":     u.Chunks,
		"received":   received,
		"state":      state,
		"expires":    u.ExpiresAt.UTC().Format(types.TimeFormatRFC3339),
	}
	if state == types.ChunkedStateCompleted && u.FileURL != "" {
		params["url"] = u.FileURL
		params["size"] = u.Size
	}
	return params
}

// largeFileChunkedHTTP handles all /v0/file/chunked/ endpoints.
func largeFileChunkedHTTP(wrt http.ResponseWriter, req *http.Request) {
	now := types.TimeNow()
	wrt.Header().Set("Cache-Control", "private, no-cache")

	mh := store.Store.GetMediaHandler()
	ch, supportsChunked := mh.(media.ChunkedHandler)

	if supportsChunked {
		headers, status := ch.ChunkedCORSHeaders(req.Method, req.Header)
		for name, values := range headers {
			for _, value := range values {
				wrt.Header().Add(name, value)
			}
		}
		if req.Method == http.MethodOptions {
			if status <= 0 {
				status = http.StatusNoContent
			}
			wrt.WriteHeader(status)
			return
		}
	} else if req.Method == http.MethodOptions {
		wrt.WriteHeader(http.StatusNoContent)
		return
	}

	// API key check.
	if isValid, _ := checkAPIKey(getChunkedAPIKey(req)); !isValid {
		writeChunkedJSON(wrt, ErrAPIKeyRequired(now))
		return
	}

	// Authentication check.
	authMethod, secret := getChunkedHttpAuth(req)
	uid, challenge, err := authFileRequest(authMethod, secret, req.URL.Query().Get("sid"), getRemoteAddr(req))
	if err != nil {
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}
	if challenge != nil {
		writeChunkedJSON(wrt, InfoChallenge("", now, challenge))
		return
	}
	if uid.IsZero() {
		writeChunkedJSON(wrt, ErrAuthRequired("", "", now, now))
		return
	}

	// Chunked upload must be enabled in config and backed by a supported media handler (fs).
	mgr := globals.chunkedUploads
	if mgr == nil || !supportsChunked {
		writeChunkedJSON(wrt, ErrNotImplemented("", "", now, now))
		return
	}

	idx := strings.Index(req.URL.Path, chunkedPrefix)
	if idx < 0 {
		writeChunkedJSON(wrt, ErrNotFound("", "", now))
		return
	}
	rel := req.URL.Path[idx+len(chunkedPrefix):]

	if rel == "" {
		if req.Method != http.MethodPost {
			writeChunkedJSON(wrt, ErrOperationNotAllowed("", "", now))
			return
		}
		mgr.handleCreate(wrt, req, uid, now)
		return
	}

	parts := strings.Split(rel, "/")
	switch len(parts) {
	case 1:
		id := parts[0]
		if !chunkedSessionIDRe.MatchString(id) {
			writeChunkedJSON(wrt, ErrNotFound("", "", now))
			return
		}
		switch req.Method {
		case http.MethodGet:
			mgr.handleGet(wrt, uid, id, now)
		case http.MethodDelete:
			mgr.handleDelete(wrt, uid, id, ch, now)
		default:
			writeChunkedJSON(wrt, ErrOperationNotAllowed("", "", now))
		}
	case 2:
		id, second := parts[0], parts[1]
		if !chunkedSessionIDRe.MatchString(id) || second == "" {
			writeChunkedJSON(wrt, ErrNotFound("", "", now))
			return
		}
		if second == "complete" {
			if req.Method != http.MethodPost {
				writeChunkedJSON(wrt, ErrOperationNotAllowed("", "", now))
				return
			}
			mgr.handleComplete(wrt, req, uid, id, mh, ch, now)
			return
		}
		if req.Method != http.MethodPut {
			writeChunkedJSON(wrt, ErrOperationNotAllowed("", "", now))
			return
		}
		chunkIdx, err := strconv.Atoi(second)
		if err != nil || chunkIdx < 0 || strconv.Itoa(chunkIdx) != second {
			writeChunkedJSON(wrt, ErrMalformed("", "", now))
			return
		}
		mgr.handlePutPart(wrt, req, uid, id, chunkIdx, ch, now)
	default:
		writeChunkedJSON(wrt, ErrNotFound("", "", now))
	}
}

type chunkedCreateRequest struct {
	Topic  string `json:"topic"`
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	Mime   string `json:"mime"`
	SHA256 string `json:"sha256"`
	Key    string `json:"key"`
}

func (m *chunkedUploadManager) handleCreate(wrt http.ResponseWriter, req *http.Request, uid types.Uid, now time.Time) {
	req.Body = http.MaxBytesReader(wrt, req.Body, chunkedCreateBodyLimit)
	var body chunkedCreateRequest
	dec := json.NewDecoder(req.Body)
	if err := dec.Decode(&body); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeChunkedJSON(wrt, ErrTooLarge("", "", now))
			return
		}
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}

	canonTopic, topicErrCode := resolveChunkedTopic(uid, body.Topic)
	if topicErrCode == http.StatusBadRequest {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}
	if topicErrCode == http.StatusForbidden {
		writeChunkedJSON(wrt, ErrPermissionDenied("", "", now))
		return
	}

	if body.Name == "" || !utf8.ValidString(body.Name) || utf8.RuneCountInString(body.Name) > 255 || strings.ContainsRune(body.Name, '\x00') {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}
	if body.Size <= 0 {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}
	if body.Size > m.maxSize {
		writeChunkedJSON(wrt, ErrTooLarge("", "", now))
		return
	}
	if !chunkedSHA256Re.MatchString(body.SHA256) {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}
	if !chunkedClientKeyRe.MatchString(body.Key) {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}
	mimeHint := strings.TrimSpace(body.Mime)
	if mimeHint == "" {
		mimeHint = "application/octet-stream"
	}
	if len(mimeHint) > 255 {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}

	canWrite, err := store.Chunked.CanWriteTopic(uid, canonTopic)
	if err != nil {
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}
	if !canWrite {
		writeChunkedJSON(wrt, ErrPermissionDenied("", "", now))
		return
	}

	chunks := int((body.Size + m.chunkSize - 1) / m.chunkSize)
	session := &types.ChunkedUpload{
		Id:        store.Store.GetUidString(),
		UserId:    uid,
		ClientKey: body.Key,
		Topic:     canonTopic,
		Name:      body.Name,
		MimeType:  mimeHint,
		Size:      body.Size,
		ChunkSize: m.chunkSize,
		Chunks:    chunks,
		SHA256:    body.SHA256,
		State:     types.ChunkedStateUploading,
		CreatedAt: now,
		UpdatedAt: now,
		ExpiresAt: now.Add(m.sessionTTL),
	}

	got, created, err := store.Chunked.Create(session, m.quota)
	if err != nil {
		switch {
		case errors.Is(err, types.ErrChunkedConflict):
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "conflict", now, nil))
		case errors.Is(err, types.ErrChunkedQuotaExceeded):
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusTooManyRequests, "too many requests", now, map[string]any{
				"what":        "quota",
				"retry_after": 5000,
				"reason":      "cancel unfinished uploads first",
			}))
		default:
			writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		}
		return
	}

	code, text := http.StatusOK, "ok"
	if created {
		code, text = http.StatusCreated, "created"
	}
	logs.Info.Printf("chunked upload create: id=%s uid=%s size=%d chunks=%d created=%v", got.Id, uid, got.Size, got.Chunks, created)
	writeChunkedJSON(wrt, chunkedCtrlResponse(code, text, now, chunkedSessionParams(got, now)))
}

func (m *chunkedUploadManager) handleGet(wrt http.ResponseWriter, uid types.Uid, id string, now time.Time) {
	u, err := store.Chunked.Get(id, uid)
	if err != nil {
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}
	writeChunkedJSON(wrt, NoErrParams("", "", now, chunkedSessionParams(u, now)))
}

// acquireChunk takes one of the node's slots and one of the user's.
func (m *chunkedUploadManager) acquireChunk(uid types.Uid) bool {
	m.userLock.Lock()
	defer m.userLock.Unlock()
	if m.userChunks[uid] >= maxChunksPerUser {
		return false
	}
	select {
	case m.chunkSem <- struct{}{}:
		m.userChunks[uid]++
		return true
	default:
		return false
	}
}

func (m *chunkedUploadManager) releaseChunk(uid types.Uid) {
	<-m.chunkSem
	m.userLock.Lock()
	defer m.userLock.Unlock()
	if m.userChunks[uid]--; m.userChunks[uid] == 0 {
		delete(m.userChunks, uid)
	}
}

// withoutPath drops file names, which contain digests, from the error.
func withoutPath(err error) error {
	var path *os.PathError
	var link *os.LinkError
	if errors.As(err, &path) {
		return path.Err
	} else if errors.As(err, &link) {
		return link.Err
	}
	return err
}

func expectedChunkSize(u *types.ChunkedUpload, chunkIdx int) int64 {
	if chunkIdx < u.Chunks-1 {
		return u.ChunkSize
	}
	return u.Size - int64(chunkIdx)*u.ChunkSize
}

func (m *chunkedUploadManager) handlePutPart(wrt http.ResponseWriter, req *http.Request, uid types.Uid, id string, chunkIdx int, ch media.ChunkedHandler, now time.Time) {
	// Also applies to rejected requests: the server reads the rest of the body
	// before it replies.
	limit := m.chunkGrace + time.Duration(m.chunkSize/chunkMinRate)*time.Second
	conn := http.NewResponseController(wrt)
	conn.SetReadDeadline(time.Now().Add(limit))
	conn.SetWriteDeadline(time.Now().Add(limit + time.Minute))

	hdrSHA := req.Header.Get("X-Chunk-SHA256")
	if hdrSHA == "" {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}
	if !chunkedSHA256Re.MatchString(hdrSHA) {
		writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusUnprocessableEntity, "invalid chunk checksum", now, nil))
		return
	}

	u, err := store.Chunked.Get(id, uid)
	if err != nil {
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}
	if u.State == types.ChunkedStateExpired || (u.State == types.ChunkedStateUploading && !u.ExpiresAt.After(now)) {
		writeChunkedJSON(wrt, ErrGone("", "", now))
		return
	}
	if u.State != types.ChunkedStateUploading {
		writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "conflict", now, nil))
		return
	}
	if chunkIdx < 0 || chunkIdx >= u.Chunks {
		writeChunkedJSON(wrt, ErrMalformed("", "", now))
		return
	}

	wantLen := expectedChunkSize(u, chunkIdx)
	if req.ContentLength > u.ChunkSize {
		writeChunkedJSON(wrt, ErrTooLarge("", "", now))
		return
	}
	if req.ContentLength >= 0 && req.ContentLength != wantLen {
		writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusUnprocessableEntity, "invalid chunk length", now, nil))
		return
	}

	if !m.acquireChunk(uid) {
		writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusServiceUnavailable, "service unavailable", now, map[string]any{
			"what":        "busy",
			"retry_after": 1000,
		}))
		return
	}
	defer m.releaseChunk(uid)

	body := http.MaxBytesReader(wrt, req.Body, u.ChunkSize)
	gotSHA, err := ch.WriteChunk(id, chunkIdx, wantLen, u.ChunkSize, hdrSHA, body)
	if err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			writeChunkedJSON(wrt, ErrTooLarge("", "", now))
		case errors.Is(err, os.ErrDeadlineExceeded):
			wrt.Header().Set("Connection", "close")
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusRequestTimeout, "request timeout", now, nil))
		case errors.Is(err, media.ErrChunkInvalid):
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusUnprocessableEntity, "chunk validation failed", now, nil))
		case errors.Is(err, os.ErrNotExist):
			// The directory was removed: the session has ended in the meantime.
			m.replyAfterFenceLoss(wrt, uid, id, now)
		default:
			logs.Warn.Printf("chunked upload part write failed: id=%s uid=%s chunk=%d err=%v", id, uid, chunkIdx, withoutPath(err))
			writeChunkedJSON(wrt, ErrUnknown("", "", now))
		}
		return
	}

	part := &types.ChunkPart{
		UploadId:  id,
		ChunkIdx:  chunkIdx,
		Size:      wantLen,
		SHA256:    gotSHA,
		CreatedAt: now,
	}
	updated, dup, err := store.Chunked.PutPart(id, uid, part, types.TimeNow().Add(m.sessionTTL))
	if err != nil {
		// Don't remove the file: a parallel request may have committed the same
		// content, or this commit may have succeeded with the reply lost. The
		// periodic cleanup removes it unless the database refers to it.
		// Other content than the committed one is certainly useless. It must not
		// pile up on the disk until then.
		if errors.Is(err, types.ErrChunkedConflict) {
			if _, parts, ierr := store.Chunked.InspectSession(id); ierr == nil {
				for _, p := range parts {
					if p.ChunkIdx == chunkIdx && p.SHA256 != gotSHA {
						_ = ch.RemoveChunkFile(id, chunkIdx, gotSHA)
					}
				}
			}
		}
		switch {
		case errors.Is(err, types.ErrChunkedConflict):
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "conflict", now, nil))
		case errors.Is(err, types.ErrChunkedExpired):
			writeChunkedJSON(wrt, ErrGone("", "", now))
		default:
			writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		}
		return
	}

	params := chunkedSessionParams(updated, types.TimeNow())
	params["chunk"] = chunkIdx
	logs.Info.Printf("chunked upload part: id=%s uid=%s chunk=%d dup=%v", id, uid, chunkIdx, dup)
	writeChunkedJSON(wrt, NoErrParams("", "", now, params))
}

func (m *chunkedUploadManager) handleComplete(wrt http.ResponseWriter, req *http.Request, uid types.Uid, id string, mh media.Handler, ch media.ChunkedHandler, now time.Time) {
	// Discard optional small body.
	_, _ = io.Copy(io.Discard, io.LimitReader(req.Body, 1024))

	u, err := store.Chunked.Get(id, uid)
	if err != nil {
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}

	canWrite, err := store.Chunked.CanWriteTopic(uid, u.Topic)
	if err != nil {
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}
	if !canWrite {
		writeChunkedJSON(wrt, ErrPermissionDenied("", "", now))
		return
	}

	// The client asks again if another request is still merging.
	deadline := time.Now().Add(20 * time.Second)
	http.NewResponseController(wrt).SetWriteDeadline(time.Now().Add(5 * time.Minute))
	backoff := 50 * time.Millisecond

	for {
		claim, err := store.Chunked.ClaimMerge(id, uid, m.mergeLease)
		if err != nil {
			switch {
			case errors.Is(err, types.ErrChunkedConflict):
				writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "conflict", now, nil))
			case errors.Is(err, types.ErrChunkedExpired):
				writeChunkedJSON(wrt, ErrGone("", "", now))
			default:
				writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
			}
			return
		}

		if claim.AlreadyCompleted {
			writeChunkedJSON(wrt, NoErrParams("", "", now, map[string]any{
				"url":  claim.Upload.FileURL,
				"size": claim.Upload.Size,
			}))
			return
		}

		if len(claim.Missing) > 0 {
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "missing chunks", now, map[string]any{
				"missing": claim.Missing,
			}))
			return
		}

		if claim.InProgress {
			if time.Now().After(deadline) {
				writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusServiceUnavailable, "service unavailable", now, map[string]any{
					"what":        "busy",
					"retry_after": 2000,
				}))
				return
			}
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-req.Context().Done():
				timer.Stop()
				return
			}
			if backoff < 200*time.Millisecond {
				backoff *= 2
			}
			cur, gerr := store.Chunked.Get(id, uid)
			if gerr != nil {
				writeChunkedJSON(wrt, decodeStoreError(gerr, "", now, nil))
				return
			}
			switch cur.State {
			case types.ChunkedStateCompleted:
				writeChunkedJSON(wrt, NoErrParams("", "", now, map[string]any{
					"url":  cur.FileURL,
					"size": cur.Size,
				}))
				return
			case types.ChunkedStateFailed:
				writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusUnprocessableEntity, "file checksum mismatch", now, nil))
				return
			case types.ChunkedStateCancelled:
				writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "conflict", now, nil))
				return
			case types.ChunkedStateExpired:
				writeChunkedJSON(wrt, ErrGone("", "", now))
				return
			default:
				// Either still merging or released/stale: loop back to ClaimMerge.
				continue
			}
		}

		if !claim.Claimed {
			writeChunkedJSON(wrt, ErrUnknown("", "", now))
			return
		}

		// We own the DB merge lease for epoch. Acquire per-node merge concurrency slot.
		epoch := claim.Upload.MergeEpoch
		slotTimer := time.NewTimer(50 * time.Millisecond)
		select {
		case m.mergeSem <- struct{}{}:
			slotTimer.Stop()
		case <-slotTimer.C:
			_ = store.Chunked.ReleaseMerge(id, epoch)
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusServiceUnavailable, "service unavailable", now, map[string]any{
				"what":        "busy",
				"retry_after": 2000,
			}))
			return
		case <-req.Context().Done():
			slotTimer.Stop()
			_ = store.Chunked.ReleaseMerge(id, epoch)
			return
		}

		m.executeMerge(wrt, uid, claim, mh, ch, now)
		<-m.mergeSem
		return
	}
}

func (m *chunkedUploadManager) executeMerge(wrt http.ResponseWriter, uid types.Uid, claim *types.ChunkedClaimResult, mh media.Handler, ch media.ChunkedHandler, now time.Time) {
	id := claim.Upload.Id
	epoch := claim.Upload.MergeEpoch

	lastRenew := time.Now()
	renewEvery := m.mergeLease / 3
	if renewEvery < 50*time.Millisecond {
		renewEvery = 50 * time.Millisecond
	}

	tmpPath, head, err := ch.MergeChunks(id, epoch, claim.Parts, claim.Upload.Size, claim.Upload.SHA256, func() error {
		if time.Since(lastRenew) >= renewEvery {
			if rerr := store.Chunked.RenewMerge(id, epoch, m.mergeLease); rerr != nil {
				return rerr
			}
			lastRenew = time.Now()
		}
		return nil
	})
	if err != nil {
		var lost *media.ChunkLostError
		switch {
		case errors.Is(err, media.ErrChunkChecksumMismatch):
			_ = store.Chunked.FailMerge(id, epoch)
			_ = ch.RemoveStagingDir(id)
			logs.Info.Printf("chunked upload merge checksum mismatch: id=%s uid=%s", id, uid)
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusUnprocessableEntity, "file checksum mismatch", now, nil))
		case errors.Is(err, types.ErrChunkedMergeFenceLost):
			m.replyAfterFenceLoss(wrt, uid, id, now)
		case errors.As(err, &lost):
			// The file is gone or damaged, e.g. after a power failure. Ask for it again.
			logs.Warn.Printf("chunked upload: chunk lost: id=%s uid=%s chunk=%d", id, uid, lost.Index)
			if derr := store.Chunked.DropPart(id, epoch, lost.Index); derr != nil {
				_ = store.Chunked.ReleaseMerge(id, epoch)
				m.replyAfterFenceLoss(wrt, uid, id, now)
				return
			}
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "missing chunks", now, map[string]any{
				"missing": []int{lost.Index},
			}))
		case errors.Is(err, os.ErrNotExist):
			// The directory was removed: the session has ended in the meantime.
			_ = store.Chunked.ReleaseMerge(id, epoch)
			m.replyAfterFenceLoss(wrt, uid, id, now)
		default:
			_ = store.Chunked.ReleaseMerge(id, epoch)
			logs.Warn.Printf("chunked upload merge failed: id=%s uid=%s epoch=%d err=%v", id, uid, epoch, withoutPath(err))
			writeChunkedJSON(wrt, ErrUnknown("", "", now))
		}
		return
	}

	if m.testBeforeFinalize != nil {
		if err := m.testBeforeFinalize(); err != nil {
			_ = os.Remove(tmpPath)
			_ = store.Chunked.ReleaseMerge(id, epoch)
			writeChunkedJSON(wrt, ErrUnknown("", "", now))
			return
		}
	}

	mimeType := detectUploadMimeType(head, claim.Upload.MimeType)
	fdef := &types.FileDef{
		ObjHeader: types.ObjHeader{
			Id: store.Store.GetUidString(),
		},
		User:     uid.String(),
		MimeType: mimeType,
		Size:     claim.Upload.Size,
	}
	fdef.InitTimes()

	fileURL, err := ch.FinalizeMerged(tmpPath, fdef, store.Files.StartUpload)
	if err != nil {
		_, _ = store.Files.FinishUpload(fdef, false, 0)
		_ = store.Chunked.ReleaseMerge(id, epoch)
		if errors.Is(err, os.ErrNotExist) {
			m.replyAfterFenceLoss(wrt, uid, id, now)
			return
		}
		logs.Warn.Printf("chunked upload finalize file failed: id=%s uid=%s err=%v", id, uid, withoutPath(err))
		writeChunkedJSON(wrt, ErrUnknown("", "", now))
		return
	}

	done, err := store.Chunked.FinishMerge(id, epoch, fdef, fileURL)
	if err != nil {
		if errors.Is(err, types.ErrChunkedMergeFenceLost) {
			// Certainly not committed.
			_, _ = store.Files.FinishUpload(fdef, false, 0)
			_ = mh.Delete([]string{fdef.Location})
			if done != nil && done.State == types.ChunkedStateCompleted {
				writeChunkedJSON(wrt, NoErrParams("", "", now, map[string]any{
					"url":  done.FileURL,
					"size": done.Size,
				}))
				return
			}
			m.replyAfterFenceLoss(wrt, uid, id, now)
			return
		}
		// The commit may have succeeded with the reply lost, so the file must stay.
		// Releasing has no effect then, and the next attempt gets the same URL.
		// Otherwise the file is collected as any other unused one.
		_ = store.Chunked.ReleaseMerge(id, epoch)
		logs.Warn.Printf("chunked upload finish merge db failed: id=%s uid=%s err=%v", id, uid, err)
		writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusServiceUnavailable, "service unavailable", now, map[string]any{
			"what":        "busy",
			"retry_after": 1000,
		}))
		return
	}

	_ = ch.RemoveStagingDir(id)
	logs.Info.Printf("chunked upload complete: id=%s uid=%s file=%s size=%d", id, uid, fdef.Id, done.Size)
	writeChunkedJSON(wrt, NoErrParams("", "", now, map[string]any{
		"url":  done.FileURL,
		"size": done.Size,
	}))
}

func (m *chunkedUploadManager) replyAfterFenceLoss(wrt http.ResponseWriter, uid types.Uid, id string, now time.Time) {
	cur, err := store.Chunked.Get(id, uid)
	if err != nil {
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}
	switch cur.State {
	case types.ChunkedStateCompleted:
		writeChunkedJSON(wrt, NoErrParams("", "", now, map[string]any{
			"url":  cur.FileURL,
			"size": cur.Size,
		}))
	case types.ChunkedStateCancelled, types.ChunkedStateFailed:
		writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "conflict", now, nil))
	case types.ChunkedStateExpired:
		writeChunkedJSON(wrt, ErrGone("", "", now))
	default:
		writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusServiceUnavailable, "service unavailable", now, map[string]any{
			"what":        "busy",
			"retry_after": 1000,
		}))
	}
}

func (m *chunkedUploadManager) handleDelete(wrt http.ResponseWriter, uid types.Uid, id string, ch media.ChunkedHandler, now time.Time) {
	u, err := store.Chunked.Cancel(id, uid)
	if err != nil {
		if errors.Is(err, types.ErrChunkedConflict) {
			writeChunkedJSON(wrt, chunkedCtrlResponse(http.StatusConflict, "conflict", now, nil))
			return
		}
		writeChunkedJSON(wrt, decodeStoreError(err, "", now, nil))
		return
	}
	_ = ch.RemoveStagingDir(id)
	logs.Info.Printf("chunked upload cancel: id=%s uid=%s", id, uid)
	writeChunkedJSON(wrt, NoErrParams("", "", now, map[string]any{
		"id":    u.Id,
		"state": u.State,
	}))
}

// runChunkedGCOnce executes one pass of expired-session cleanup and crash-safe disk orphan reclamation.
func runChunkedGCOnce(rowRetention, orphanMinAge time.Duration, blockSize int) error {
	mh := store.Store.GetMediaHandler()
	ch, ok := mh.(media.ChunkedHandler)
	if !ok {
		return nil
	}

	gcRes, err := store.Chunked.GC(types.TimeNow(), rowRetention, blockSize)
	if err != nil {
		if errors.Is(err, types.ErrUnsupported) {
			return nil
		}
		return err
	}
	for _, id := range gcRes.CleanupDirIDs {
		if rerr := ch.RemoveStagingDir(id); rerr != nil {
			logs.Warn.Printf("chunked gc: remove staging dir id=%s err=%v", id, withoutPath(rerr))
		}
	}

	dirs, err := ch.ListStagingDirs()
	if err != nil {
		return err
	}
	for _, id := range dirs {
		u, parts, err := store.Chunked.InspectSession(id)
		if err != nil {
			continue
		}
		if u == nil ||
			u.State == types.ChunkedStateExpired ||
			u.State == types.ChunkedStateCancelled ||
			u.State == types.ChunkedStateFailed ||
			u.State == types.ChunkedStateCompleted {
			_ = ch.RemoveStagingDir(id)
			continue
		}
		valid := make(map[int]string, len(parts))
		for _, p := range parts {
			valid[p.ChunkIdx] = p.SHA256
		}
		_ = ch.CleanSessionOrphans(id, u.MergeEpoch, valid, orphanMinAge)
	}
	return nil
}

// chunkedRunGarbageCollection periodically reclaims expired, cancelled, failed, and orphaned staging files.
func chunkedRunGarbageCollection(period, rowRetention, orphanMinAge time.Duration, blockSize int) chan<- bool {
	stop := make(chan bool)
	go func() {
		// Initial pass shortly after startup to reclaim any leftovers from a previous crash.
		if err := runChunkedGCOnce(rowRetention, orphanMinAge, blockSize); err != nil {
			logs.Warn.Println("chunked gc startup:", err)
		}
		if period < time.Second {
			period = time.Second
		}
		jittered := (period >> 1) + (period >> 2) + time.Duration(rand.Int63n(int64(period>>1)+1))
		ticker := time.NewTicker(jittered)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := runChunkedGCOnce(rowRetention, orphanMinAge, blockSize); err != nil {
					logs.Warn.Println("chunked gc:", err)
				}
			case <-stop:
				return
			}
		}
	}()
	return stop
}
