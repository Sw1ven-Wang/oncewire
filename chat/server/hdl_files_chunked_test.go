//go:build mysql

package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ms "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/tinode/chat/server/auth"
	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/media"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

type chunkedTestEnv struct {
	db        *sqlx.DB
	dbName    string
	uploadDir string
	apiKey    string
	mux       *http.ServeMux
	alice     types.Uid
	bob       types.Uid
	carol     types.Uid
	topic     string
	tokens    map[types.Uid]string
	logBuf    *bytes.Buffer
}

type staticTokenAuth struct {
	tokens map[string]types.Uid
}

func (a *staticTokenAuth) Init(json.RawMessage, string) error                        { return nil }
func (a *staticTokenAuth) IsInitialized() bool                                       { return true }
func (a *staticTokenAuth) AddRecord(*auth.Rec, []byte, string) (*auth.Rec, error)    { return nil, nil }
func (a *staticTokenAuth) UpdateRecord(*auth.Rec, []byte, string) (*auth.Rec, error) { return nil, nil }
func (a *staticTokenAuth) Authenticate(secret []byte, _ string) (*auth.Rec, []byte, error) {
	if uid, ok := a.tokens[string(secret)]; ok {
		return &auth.Rec{Uid: uid, AuthLevel: auth.LevelAuth, State: types.StateOK}, nil, nil
	}
	return nil, nil, types.ErrFailed
}
func (a *staticTokenAuth) AsTag(string) string { return "" }
func (a *staticTokenAuth) GenSecret(*auth.Rec) ([]byte, time.Time, error) {
	return nil, time.Time{}, nil
}
func (a *staticTokenAuth) IsUnique([]byte, string) (bool, error) { return true, nil }
func (a *staticTokenAuth) DelRecords(types.Uid) error            { return nil }
func (a *staticTokenAuth) RestrictedTags() ([]string, error)     { return nil, nil }
func (a *staticTokenAuth) GetRealName() string                   { return "testtoken" }
func (a *staticTokenAuth) GetResetParams(types.Uid) (map[string]any, error) {
	return nil, nil
}

func makeTestAPIKey(salt []byte) string {
	// Tinode API key format: [1:ver][4:appid][2:seq][1:who][16:HMAC-MD5] = 24 bytes.
	var payload [8]byte
	payload[0] = 1
	binary.LittleEndian.PutUint32(payload[1:5], 1)
	binary.LittleEndian.PutUint16(payload[5:7], 1)
	payload[7] = 0
	mac := hmac.New(md5.New, salt)
	mac.Write(payload[:])
	sig := mac.Sum(nil)
	raw := append(payload[:], sig...)
	return base64.URLEncoding.EncodeToString(raw)
}

func shaHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

var testAuthOnce sync.Once
var testAuthHandler = &staticTokenAuth{tokens: make(map[string]types.Uid)}

var (
	realStoreStore    = store.Store
	realStoreFiles    = store.Files
	realStoreMessages = store.Messages
	realStoreUsers    = store.Users
	realStoreTopics   = store.Topics
	realStoreSubs     = store.Subs
	realStoreChunked  = store.Chunked
)

// Both loggers write to the same buffer.
type lockedWriter struct {
	sync.Mutex
	w io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.Lock()
	defer l.Unlock()
	return l.w.Write(p)
}

func setupChunkedHTTPMySQL(t *testing.T, cfg *chunkedMediaConfig) *chunkedTestEnv {
	t.Helper()
	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_MYSQL_DSN is unset; requires a MySQL server with CREATE DATABASE privileges")
	}
	prevStore, prevFiles, prevMessages := store.Store, store.Files, store.Messages
	prevUsers, prevTopics, prevSubs, prevChunked := store.Users, store.Topics, store.Subs, store.Chunked
	prevAdp := realStoreStore.GetAdapter()
	store.Store, store.Files, store.Messages = realStoreStore, realStoreFiles, realStoreMessages
	store.Users, store.Topics, store.Subs, store.Chunked = realStoreUsers, realStoreTopics, realStoreSubs, realStoreChunked
	t.Cleanup(func() {
		store.SetTestAdapter(prevAdp)
		store.Store, store.Files, store.Messages = prevStore, prevFiles, prevMessages
		store.Users, store.Topics, store.Subs, store.Chunked = prevUsers, prevTopics, prevSubs, prevChunked
	})
	parsed, err := ms.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	dbName := fmt.Sprintf("tinode_chunked_%d", time.Now().UnixNano())
	parsed.DBName = dbName
	parsed.ParseTime = true

	storeConf, _ := json.Marshal(map[string]any{
		"uid_key":     base64.StdEncoding.EncodeToString([]byte("0123456789abcdef")),
		"use_adapter": "mysql",
		"adapters": map[string]any{
			"mysql": map[string]any{
				"dsn":            parsed.FormatDSN(),
				"max_open_conns": 32,
				"max_idle_conns": 16,
				"sql_timeout":    10,
			},
		},
	})

	if store.Store.IsOpen() {
		_ = store.Store.Close()
	}
	if err := store.Store.InitDb(storeConf, false); err != nil {
		t.Fatalf("InitDb: %v", err)
	}
	_ = store.Store.Close()
	if err := store.Store.Open(1, storeConf); err != nil {
		t.Fatalf("Open: %v", err)
	}
	db := store.Store.GetAdapter().GetTestDB().(*sqlx.DB)

	uploadDir := t.TempDir()
	fsConf, _ := json.Marshal(map[string]any{"upload_dir": uploadDir})
	if err := store.Store.UseMediaHandler("fs", string(fsConf)); err != nil {
		t.Fatalf("UseMediaHandler: %v", err)
	}

	oldSalt := globals.apiKeySalt
	oldMgr := globals.chunkedUploads
	oldInfo, oldWarn := logs.Info, logs.Warn
	var logBuf bytes.Buffer
	shared := &lockedWriter{w: &logBuf}
	logs.Info = log.New(shared, "I ", 0)
	logs.Warn = log.New(shared, "W ", 0)

	salt := []byte("0123456789abcdef0123456789abcdef")
	globals.apiKeySalt = salt
	globals.chunkedUploads = newChunkedUploadManager(cfg)

	testAuthOnce.Do(func() {
		store.RegisterAuthScheme("testtoken", testAuthHandler)
	})

	alice := store.EncodeUid(101)
	bob := store.EncodeUid(102)
	carol := store.EncodeUid(103)
	topic := "grpChunked01"

	db.MustExec("INSERT INTO users(id,createdat,updatedat) VALUES(101,NOW(),NOW()),(102,NOW(),NOW()),(103,NOW(),NOW())")
	db.MustExec("INSERT INTO topics(name,createdat,updatedat,owner) VALUES(?,NOW(),NOW(),101)", topic)
	db.MustExec("INSERT INTO subscriptions(topic,userid,createdat,updatedat,modewant,modegiven) VALUES(?,101,NOW(),NOW(),'JRWPS','JRWPS'),(?,102,NOW(),NOW(),'JRWPS','JRWPS')", topic, topic)

	tokens := map[types.Uid]string{
		alice: "secret-alice-token-xyz",
		bob:   "secret-bob-token-xyz",
		carol: "secret-carol-token-xyz",
	}
	testAuthHandler.tokens = map[string]types.Uid{
		tokens[alice]: alice,
		tokens[bob]:   bob,
		tokens[carol]: carol,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v0/file/chunked/", largeFileChunkedHTTP)
	mux.HandleFunc("/v0/file/s/", largeFileServeHTTP)

	t.Cleanup(func() {
		_, _ = db.Exec("DROP DATABASE " + dbName)
		_ = store.Store.Close()
		globals.apiKeySalt = oldSalt
		globals.chunkedUploads = oldMgr
		logs.Info, logs.Warn = oldInfo, oldWarn
	})

	return &chunkedTestEnv{
		db:        db,
		dbName:    dbName,
		uploadDir: uploadDir,
		apiKey:    makeTestAPIKey(salt),
		mux:       mux,
		alice:     alice,
		bob:       bob,
		carol:     carol,
		topic:     topic,
		tokens:    tokens,
		logBuf:    &logBuf,
	}
}

func (e *chunkedTestEnv) doReq(uid types.Uid, method, path string, body io.Reader, headers map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	req := httptest.NewRequest(method, path, body)
	req.Header.Set("X-Tinode-APIKey", e.apiKey)
	if !uid.IsZero() {
		tok := e.tokens[uid]
		req.Header.Set("X-Tinode-Auth", "testtoken "+base64.StdEncoding.EncodeToString([]byte(tok)))
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	e.mux.ServeHTTP(rec, req)
	var parsed map[string]any
	if strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
		_ = json.Unmarshal(rec.Body.Bytes(), &parsed)
	}
	return rec, parsed
}

func ctrlParams(resp map[string]any) map[string]any {
	ctrl, _ := resp["ctrl"].(map[string]any)
	params, _ := ctrl["params"].(map[string]any)
	return params
}

func TestChunkedHTTPFullLifecycleConcurrencyAndSecurity(t *testing.T) {
	env := setupChunkedHTTPMySQL(t, &chunkedMediaConfig{
		MaxSize:             64 * 1024,
		ChunkSize:           4 * 1024,
		SessionTTL:          3600,
		MaxSessionsPerUser:  4,
		MaxBytesPerUser:     128 * 1024,
		MaxConcurrentChunks: 8,
		MaxConcurrentMerges: 2,
		MergeLeaseSeconds:   60,
	})

	// Build a 10 KiB payload (3 chunks: 4096, 4096, 2048).
	payload := make([]byte, 10*1024)
	copy(payload, "hello chunked upload text content ")
	for i := 34; i < len(payload); i++ {
		payload[i] = byte('a' + (i % 26))
	}
	wholeSHA := shaHex(payload)
	secretFilename := "super-secret-filename-do-not-log.txt"

	// 1. Create session (201), idempotent repeat (200), conflicting repeat (409).
	createBody, _ := json.Marshal(map[string]any{
		"topic":  env.topic,
		"name":   secretFilename,
		"size":   len(payload),
		"mime":   "text/plain",
		"sha256": wholeSHA,
		"key":    "11111111-1111-4111-8111-111111111111",
	})
	rec, body := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(createBody), map[string]string{"Content-Type": "application/json"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create code=%d body=%s", rec.Code, rec.Body.String())
	}
	p := ctrlParams(body)
	uploadID := p["id"].(string)
	if int(p["chunks"].(float64)) != 3 || int(p["chunk_size"].(float64)) != 4096 {
		t.Fatalf("unexpected create params: %+v", p)
	}

	// Idempotent repeat -> 200 with same id.
	rec2, body2 := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(createBody), map[string]string{"Content-Type": "application/json"})
	if rec2.Code != http.StatusOK || ctrlParams(body2)["id"].(string) != uploadID {
		t.Fatalf("idempotent create: code=%d body=%s", rec2.Code, rec2.Body.String())
	}

	// Conflicting key -> 409.
	conflictBody, _ := json.Marshal(map[string]any{
		"topic":  env.topic,
		"name":   "other.txt",
		"size":   len(payload),
		"mime":   "text/plain",
		"sha256": wholeSHA,
		"key":    "11111111-1111-4111-8111-111111111111",
	})
	recC, _ := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(conflictBody), map[string]string{"Content-Type": "application/json"})
	if recC.Code != http.StatusConflict {
		t.Fatalf("conflict key want 409, got %d", recC.Code)
	}

	// Oversized file > max_size -> 413.
	tooBigBody, _ := json.Marshal(map[string]any{
		"topic":  env.topic,
		"name":   "huge.bin",
		"size":   65 * 1024,
		"mime":   "application/octet-stream",
		"sha256": wholeSHA,
		"key":    "22222222-2222-4222-8222-222222222222",
	})
	recBig, _ := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(tooBigBody), map[string]string{"Content-Type": "application/json"})
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized file want 413, got %d", recBig.Code)
	}

	// Non-member Carol cannot create session on env.topic -> 403.
	carolCreate, _ := json.Marshal(map[string]any{
		"topic":  env.topic,
		"name":   "x.txt",
		"size":   100,
		"mime":   "text/plain",
		"sha256": wholeSHA,
		"key":    "33333333-3333-4333-8333-333333333333",
	})
	recCarol, _ := env.doReq(env.carol, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(carolCreate), map[string]string{"Content-Type": "application/json"})
	if recCarol.Code != http.StatusForbidden {
		t.Fatalf("non-member create want 403, got %d", recCarol.Code)
	}

	// 2. Other user (Bob) accessing Alice's session -> 404 on GET/PUT/complete/DELETE.
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/v0/file/chunked/" + uploadID},
		{http.MethodPut, "/v0/file/chunked/" + uploadID + "/0"},
		{http.MethodPost, "/v0/file/chunked/" + uploadID + "/complete"},
		{http.MethodDelete, "/v0/file/chunked/" + uploadID},
	} {
		hdrs := map[string]string{}
		if tc.method == http.MethodPut {
			hdrs["X-Chunk-SHA256"] = shaHex(payload[:4096])
		}
		r, _ := env.doReq(env.bob, tc.method, tc.path, bytes.NewReader(payload[:4096]), hdrs)
		if r.Code != http.StatusNotFound {
			t.Fatalf("other user %s %s want 404, got %d", tc.method, tc.path, r.Code)
		}
	}

	// 3. Chunk PUT validation: bad length -> 422, bad sha -> 422, > chunk_size -> 413.
	c0 := payload[0:4096]
	c1 := payload[4096:8192]
	c2 := payload[8192:10240]

	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/0", bytes.NewReader(c0[:100]), map[string]string{"X-Chunk-SHA256": shaHex(c0[:100])}); r.Code != http.StatusUnprocessableEntity {
		t.Fatalf("short chunk want 422, got %d", r.Code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/0", bytes.NewReader(c0), map[string]string{"X-Chunk-SHA256": shaHex(c1)}); r.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad sha want 422, got %d", r.Code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/0", bytes.NewReader(make([]byte, 4097)), map[string]string{"X-Chunk-SHA256": shaHex(c0)}); r.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized chunk want 413, got %d", r.Code)
	}

	// Upload chunk 0 -> 200.
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/0", bytes.NewReader(c0), map[string]string{"X-Chunk-SHA256": shaHex(c0)}); r.Code != http.StatusOK {
		t.Fatalf("put chunk 0 want 200, got %d: %s", r.Code, r.Body.String())
	}
	// Duplicate chunk 0 -> 200.
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/0", bytes.NewReader(c0), map[string]string{"X-Chunk-SHA256": shaHex(c0)}); r.Code != http.StatusOK {
		t.Fatalf("dup chunk 0 want 200, got %d", r.Code)
	}
	// Conflicting chunk 0 -> 409.
	badC0 := append([]byte(nil), c0...)
	badC0[0] ^= 0xff
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/0", bytes.NewReader(badC0), map[string]string{"X-Chunk-SHA256": shaHex(badC0)}); r.Code != http.StatusConflict {
		t.Fatalf("conflict chunk 0 want 409, got %d", r.Code)
	}

	// Upload chunk 2 (leave chunk 1 missing).
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/2", bytes.NewReader(c2), map[string]string{"X-Chunk-SHA256": shaHex(c2)}); r.Code != http.StatusOK {
		t.Fatalf("put chunk 2 want 200, got %d", r.Code)
	}

	// GET progress -> received=[0, 2].
	rGet, bGet := env.doReq(env.alice, http.MethodGet, "/v0/file/chunked/"+uploadID, nil, nil)
	if rGet.Code != http.StatusOK {
		t.Fatalf("get want 200, got %d", rGet.Code)
	}
	rawRecv := ctrlParams(bGet)["received"].([]any)
	if len(rawRecv) != 2 || int(rawRecv[0].(float64)) != 0 || int(rawRecv[1].(float64)) != 2 {
		t.Fatalf("unexpected received: %v", rawRecv)
	}

	// Complete with missing chunk 1 -> 409 with missing:[1].
	rMiss, bMiss := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+uploadID+"/complete", nil, nil)
	if rMiss.Code != http.StatusConflict {
		t.Fatalf("missing complete want 409, got %d", rMiss.Code)
	}
	missingArr := ctrlParams(bMiss)["missing"].([]any)
	if len(missingArr) != 1 || int(missingArr[0].(float64)) != 1 {
		t.Fatalf("unexpected missing: %v", missingArr)
	}

	// Upload missing chunk 1.
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+uploadID+"/1", bytes.NewReader(c1), map[string]string{"X-Chunk-SHA256": shaHex(c1)}); r.Code != http.StatusOK {
		t.Fatalf("put chunk 1 want 200, got %d", r.Code)
	}

	// 4. 20 concurrent complete requests -> all 20 return 200 with SAME url, only ONE file created!
	var wg sync.WaitGroup
	start := make(chan struct{})
	urls := make(chan string, 20)
	for range 20 {
		wg.Go(func() {
			<-start
			r, b := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+uploadID+"/complete", nil, nil)
			if r.Code != http.StatusOK {
				t.Errorf("concurrent complete code=%d body=%s", r.Code, r.Body.String())
				return
			}
			cp := ctrlParams(b)
			if int(cp["size"].(float64)) != len(payload) {
				t.Errorf("unexpected size: %v", cp["size"])
			}
			urls <- cp["url"].(string)
		})
	}
	close(start)
	wg.Wait()
	close(urls)

	var finalURL string
	count := 0
	for u := range urls {
		count++
		if finalURL == "" {
			finalURL = u
		} else if u != finalURL {
			t.Fatalf("different URLs returned: %q vs %q", finalURL, u)
		}
	}
	if count != 20 || finalURL == "" {
		t.Fatalf("expected 20 identical URLs, got count=%d url=%q", count, finalURL)
	}

	// Verify only 1 row in fileuploads and 1 regular file in uploadDir (staging dir removed).
	var fileRows int
	if err := env.db.Get(&fileRows, "SELECT COUNT(*) FROM fileuploads"); err != nil || fileRows != 1 {
		t.Fatalf("fileuploads count=%d want 1 err=%v", fileRows, err)
	}
	if _, err := os.Stat(filepath.Join(env.uploadDir, ".chunked", uploadID)); !os.IsNotExist(err) {
		t.Fatalf("staging dir not removed after complete: %v", err)
	}

	// DELETE completed session -> 409.
	if r, _ := env.doReq(env.alice, http.MethodDelete, "/v0/file/chunked/"+uploadID, nil, nil); r.Code != http.StatusConflict {
		t.Fatalf("delete completed want 409, got %d", r.Code)
	}

	// 5. Download & M2 attachment permission rules!
	// Alice (uploader) can download and content matches SHA-256.
	rDown, _ := env.doReq(env.alice, http.MethodGet, finalURL, nil, nil)
	if rDown.Code != http.StatusOK || !bytes.Equal(rDown.Body.Bytes(), payload) {
		t.Fatalf("alice download code=%d len=%d", rDown.Code, rDown.Body.Len())
	}
	// Non-member Carol gets 404.
	if r, _ := env.doReq(env.carol, http.MethodGet, finalURL, nil, nil); r.Code != http.StatusNotFound {
		t.Fatalf("carol download want 404, got %d", r.Code)
	}
	// Bob (topic member, BEFORE message attached) gets 404.
	if r, _ := env.doReq(env.bob, http.MethodGet, finalURL, nil, nil); r.Code != http.StatusNotFound {
		t.Fatalf("bob unlinked download want 404, got %d", r.Code)
	}
	// Carol cannot steal/attach Alice's file ID to a message or claim it as avatar.
	if _, err := store.Messages.SaveNumbered(&types.Message{Topic: env.topic, From: env.carol.String(), Content: "steal"}, []string{finalURL}, false, types.MessageDedupKey{ID: "steal-attempt-123456"}); !errors.Is(err, types.ErrAttachmentMissing) {
		t.Fatalf("carol attach alice file want ErrAttachmentMissing, got %v", err)
	}
	// Alice sends message with attachment -> Bob can now download!
	if _, err := store.Messages.SaveNumbered(&types.Message{Topic: env.topic, From: env.alice.String(), Content: "file"}, []string{finalURL}, false, types.MessageDedupKey{ID: "alice-attach-1234567"}); err != nil {
		t.Fatalf("alice save message: %v", err)
	}
	if r, _ := env.doReq(env.bob, http.MethodGet, finalURL, nil, nil); r.Code != http.StatusOK || !bytes.Equal(r.Body.Bytes(), payload) {
		t.Fatalf("bob linked download code=%d len=%d", r.Code, r.Body.Len())
	}
	// Remove Bob from topic -> Bob can no longer download (404)!
	if err := store.RemoveMember(env.topic, env.bob); err != nil {
		t.Fatal(err)
	}
	if r, _ := env.doReq(env.bob, http.MethodGet, finalURL, nil, nil); r.Code != http.StatusNotFound {
		t.Fatalf("removed bob download want 404, got %d", r.Code)
	}

	// 6. Verify logs contain NO filename, NO sha256, NO auth token!
	logged := env.logBuf.String()
	for _, forbidden := range []string{secretFilename, wholeSHA, shaHex(c0), env.tokens[env.alice], env.tokens[env.bob]} {
		if strings.Contains(logged, forbidden) {
			t.Fatalf("sensitive value leaked in logs: %q", forbidden)
		}
	}
}

func TestChunkedHTTPMidMergeRecoveryEvictionExpiryCancelQuotaAnd501(t *testing.T) {
	env := setupChunkedHTTPMySQL(t, &chunkedMediaConfig{
		MaxSize:             64 * 1024,
		ChunkSize:           4 * 1024,
		SessionTTL:          3600,
		MaxSessionsPerUser:  2,
		MaxBytesPerUser:     8 * 1024,
		MaxConcurrentChunks: 4,
		MaxConcurrentMerges: 1,
		MergeLeaseSeconds:   1,
	})

	createSession := func(uid types.Uid, key string, data []byte, shaOverride string) (int, string, map[string]any) {
		h := shaHex(data)
		if shaOverride != "" {
			h = shaOverride
		}
		b, _ := json.Marshal(map[string]any{
			"topic":  env.topic,
			"name":   "file.bin",
			"size":   len(data),
			"mime":   "application/octet-stream",
			"sha256": h,
			"key":    key,
		})
		r, resp := env.doReq(uid, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(b), map[string]string{"Content-Type": "application/json"})
		id, _ := ctrlParams(resp)["id"].(string)
		return r.Code, id, resp
	}

	// A. Mid-merge failure recoverable!
	data := bytes.Repeat([]byte("M"), 2048)
	code, id1, _ := createSession(env.alice, "recover-key-1", data, "")
	if code != http.StatusCreated {
		t.Fatalf("create id1 code=%d", code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+id1+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)}); r.Code != http.StatusOK {
		t.Fatalf("put id1 chunk 0: %d", r.Code)
	}
	var failOnce atomic.Int32
	failOnce.Store(1)
	globals.chunkedUploads.testBeforeFinalize = func() error {
		if failOnce.Swap(0) == 1 {
			return errors.New("injected mid-merge disk failure")
		}
		return nil
	}
	if r, _ := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+id1+"/complete", nil, nil); r.Code != http.StatusInternalServerError {
		t.Fatalf("first complete with injected error want 500, got %d", r.Code)
	}
	// Retry succeeds!
	rOK, bOK := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+id1+"/complete", nil, nil)
	globals.chunkedUploads.testBeforeFinalize = nil
	if rOK.Code != http.StatusOK || ctrlParams(bOK)["url"] == "" {
		t.Fatalf("retry complete want 200, got %d %s", rOK.Code, rOK.Body.String())
	}

	// B. Whole-file SHA-256 mismatch -> 422, invalidated, staging dir removed!
	code, idBad, _ := createSession(env.alice, "badsha-key-1", data, shaHex([]byte("different-whole-file")))
	if code != http.StatusCreated {
		t.Fatalf("create idBad code=%d", code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+idBad+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)}); r.Code != http.StatusOK {
		t.Fatalf("put idBad: %d", r.Code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+idBad+"/complete", nil, nil); r.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad whole sha complete want 422, got %d", r.Code)
	}
	if _, err := os.Stat(filepath.Join(env.uploadDir, ".chunked", idBad)); !os.IsNotExist(err) {
		t.Fatalf("failed staging dir not cleaned: %v", err)
	}
	// Subsequent complete on invalidated session -> 409.
	if r, _ := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+idBad+"/complete", nil, nil); r.Code != http.StatusConflict {
		t.Fatalf("repeat complete on failed want 409, got %d", r.Code)
	}

	// C. Cancel reclaims disk, repeat cancel -> 200.
	code, idCancel, _ := createSession(env.alice, "cancel-key-1", data, "")
	if code != http.StatusCreated {
		t.Fatalf("create idCancel: %d", code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+idCancel+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)}); r.Code != http.StatusOK {
		t.Fatalf("put idCancel: %d", r.Code)
	}
	if r, _ := env.doReq(env.alice, http.MethodDelete, "/v0/file/chunked/"+idCancel, nil, nil); r.Code != http.StatusOK {
		t.Fatalf("cancel want 200, got %d", r.Code)
	}
	if _, err := os.Stat(filepath.Join(env.uploadDir, ".chunked", idCancel)); !os.IsNotExist(err) {
		t.Fatalf("cancelled staging dir not cleaned: %v", err)
	}
	if r, _ := env.doReq(env.alice, http.MethodDelete, "/v0/file/chunked/"+idCancel, nil, nil); r.Code != http.StatusOK {
		t.Fatalf("repeat cancel want 200, got %d", r.Code)
	}

	// D. Expired session reclaims disk on GC!
	code, idExp, _ := createSession(env.alice, "expire-key-1", data, "")
	if code != http.StatusCreated {
		t.Fatalf("create idExp: %d", code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+idExp+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)}); r.Code != http.StatusOK {
		t.Fatalf("put idExp: %d", r.Code)
	}
	// Force expiry in DB and run GC.
	env.db.MustExec("UPDATE chunkuploads SET expiresat=? WHERE id=?", types.TimeNow().Add(-time.Minute), idExp)
	if err := runChunkedGCOnce(24*time.Hour, time.Minute, 100); err != nil {
		t.Fatalf("GC error: %v", err)
	}
	if _, err := os.Stat(filepath.Join(env.uploadDir, ".chunked", idExp)); !os.IsNotExist(err) {
		t.Fatalf("expired staging dir not cleaned: %v", err)
	}
	if r, _ := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+idExp+"/complete", nil, nil); r.Code != http.StatusGone {
		t.Fatalf("expired complete want 410, got %d", r.Code)
	}

	// E. Quota enforcement (MaxSessionsPerUser=2, MaxBytesPerUser=8192).
	code, idQ1, _ := createSession(env.alice, "quota-key-1", make([]byte, 4096), "")
	if code != http.StatusCreated {
		t.Fatalf("q1: %d", code)
	}
	code, idQ2, _ := createSession(env.alice, "quota-key-2", make([]byte, 4096), "")
	if code != http.StatusCreated {
		t.Fatalf("q2: %d", code)
	}
	code, _, respQ3 := createSession(env.alice, "quota-key-3", make([]byte, 100), "")
	if code != http.StatusTooManyRequests || ctrlParams(respQ3)["retry_after"] == nil {
		t.Fatalf("q3 want 429 with retry_after, got %d %v", code, respQ3)
	}
	// Cancel both quota sessions.
	_, _ = env.doReq(env.alice, http.MethodDelete, "/v0/file/chunked/"+idQ1, nil, nil)
	_, _ = env.doReq(env.alice, http.MethodDelete, "/v0/file/chunked/"+idQ2, nil, nil)

	// F. Uploader evicted mid-upload -> complete returns 403!
	code, idBob, _ := createSession(env.bob, "bob-evict-key", data, "")
	if code != http.StatusCreated {
		t.Fatalf("bob create: %d", code)
	}
	if r, _ := env.doReq(env.bob, http.MethodPut, "/v0/file/chunked/"+idBob+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)}); r.Code != http.StatusOK {
		t.Fatalf("bob put: %d", r.Code)
	}
	if err := store.RemoveMember(env.topic, env.bob); err != nil {
		t.Fatal(err)
	}
	if r, _ := env.doReq(env.bob, http.MethodPost, "/v0/file/chunked/"+idBob+"/complete", nil, nil); r.Code != http.StatusForbidden {
		t.Fatalf("evicted uploader complete want 403, got %d", r.Code)
	}

	// G. Simulated process crash mid-merge (stale lease + leftover merge.1.*.tmp) recovers cleanly!
	code, idCrash, _ := createSession(env.alice, "crash-key-1", data, "")
	if code != http.StatusCreated {
		t.Fatalf("create idCrash: %d", code)
	}
	if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+idCrash+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)}); r.Code != http.StatusOK {
		t.Fatalf("put idCrash: %d", r.Code)
	}
	// Simulate crashed worker leaving state=merging with expired lease and partial temp file.
	env.db.MustExec("UPDATE chunkuploads SET state='merging', mergeepoch=1, mergeuntil=? WHERE id=?", types.TimeNow().Add(-2*time.Second), idCrash)
	partialMerge := filepath.Join(env.uploadDir, ".chunked", idCrash, "merge.1.crashed.tmp")
	if err := os.WriteFile(partialMerge, []byte("partial"), 0640); err != nil {
		t.Fatal(err)
	}
	rTakeover, bTakeover := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+idCrash+"/complete", nil, nil)
	if rTakeover.Code != http.StatusOK || ctrlParams(bTakeover)["url"] == "" {
		t.Fatalf("crash takeover want 200, got %d %s", rTakeover.Code, rTakeover.Body.String())
	}
	if _, err := os.Stat(filepath.Join(env.uploadDir, ".chunked", idCrash)); !os.IsNotExist(err) {
		t.Fatalf("staging dir including partial merge not cleaned after takeover: %v", err)
	}

	// H. Per-node chunk concurrency limit returns 503 when saturated.
	code, idBusy, _ := createSession(env.alice, "busy-key-1", data, "")
	if code != http.StatusCreated {
		t.Fatalf("create idBusy: %d", code)
	}
	for range cap(globals.chunkedUploads.chunkSem) {
		globals.chunkedUploads.chunkSem <- struct{}{}
	}
	rBusy, bBusy := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+idBusy+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)})
	for range cap(globals.chunkedUploads.chunkSem) {
		<-globals.chunkedUploads.chunkSem
	}
	if rBusy.Code != http.StatusServiceUnavailable || ctrlParams(bBusy)["retry_after"] == nil {
		t.Fatalf("saturated chunkSem want 503 with retry_after, got %d %v", rBusy.Code, bBusy)
	}

	// I. Non-fs media handler returns 501!
	type nonChunkedMedia struct{ media.Handler }
	oldStore := store.Store
	t.Cleanup(func() { store.Store = oldStore })
	// Temporarily wrap GetMediaHandler to return a handler that does not implement media.ChunkedHandler.
	store.Store = &overrideMediaStore{PersistentStorageInterface: oldStore, mh: nonChunkedMedia{}}
	if r, _ := env.doReq(env.alice, http.MethodGet, "/v0/file/chunked/"+id1, nil, nil); r.Code != http.StatusNotImplemented {
		t.Fatalf("non-fs handler want 501, got %d", r.Code)
	}
	store.Store = oldStore

	// Silence unused import if any.
	_ = slices.Contains([]string{id1}, id1)
}

type overrideMediaStore struct {
	store.PersistentStorageInterface
	mh media.Handler
}

func (s *overrideMediaStore) GetMediaHandler() media.Handler { return s.mh }

// TestChunkedHTTPConcurrentRaces exercises cancel/GC vs PUT and cancel vs complete under -race.
func TestChunkedHTTPConcurrentRaces(t *testing.T) {
	env := setupChunkedHTTPMySQL(t, &chunkedMediaConfig{
		MaxSize:             64 * 1024,
		ChunkSize:           4 * 1024,
		SessionTTL:          3600,
		MaxSessionsPerUser:  16,
		MaxBytesPerUser:     256 * 1024,
		MaxConcurrentChunks: 16,
		MaxConcurrentMerges: 4,
		MergeLeaseSeconds:   60,
	})

	// Race A: concurrent DELETE vs PUT on same session -> either PUT commits before cancel
	// or fails with 409, and after GC no staging directory or stray chunks remain on disk!
	for iter := range 5 {
		payload := bytes.Repeat([]byte{byte('a' + iter)}, 8192)
		b, _ := json.Marshal(map[string]any{
			"topic":  env.topic,
			"name":   "race.bin",
			"size":   len(payload),
			"mime":   "application/octet-stream",
			"sha256": shaHex(payload),
			"key":    fmt.Sprintf("race-del-put-%d", iter),
		})
		r, resp := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(b), map[string]string{"Content-Type": "application/json"})
		if r.Code != http.StatusCreated {
			t.Fatalf("create iter %d: %d", iter, r.Code)
		}
		id := ctrlParams(resp)["id"].(string)

		var wg sync.WaitGroup
		start := make(chan struct{})
		for c := range 2 {
			chunk := payload[c*4096 : (c+1)*4096]
			wg.Go(func() {
				<-start
				res, _ := env.doReq(env.alice, http.MethodPut, fmt.Sprintf("/v0/file/chunked/%s/%d", id, c), bytes.NewReader(chunk), map[string]string{"X-Chunk-SHA256": shaHex(chunk)})
				if res.Code != http.StatusOK && res.Code != http.StatusConflict {
					t.Errorf("put during cancel iter %d chunk %d got unexpected %d", iter, c, res.Code)
				}
			})
		}
		wg.Go(func() {
			<-start
			res, _ := env.doReq(env.alice, http.MethodDelete, "/v0/file/chunked/"+id, nil, nil)
			if res.Code != http.StatusOK {
				t.Errorf("cancel iter %d got %d", iter, res.Code)
			}
		})
		close(start)
		wg.Wait()

		if err := runChunkedGCOnce(24*time.Hour, time.Minute, 100); err != nil {
			t.Fatalf("GC iter %d: %v", iter, err)
		}
		if _, err := os.Stat(filepath.Join(env.uploadDir, ".chunked", id)); !os.IsNotExist(err) {
			t.Fatalf("staging dir remained after cancel+GC iter %d", iter)
		}
	}

	// Race B: concurrent DELETE vs complete -> strictly one outcome:
	// either complete wins (200) and DELETE returns 409 (1 fileuploads row),
	// OR DELETE wins (200) and complete returns 409 (0 fileuploads rows for this session).
	for iter := range 5 {
		payload := bytes.Repeat([]byte{byte('A' + iter)}, 4096)
		b, _ := json.Marshal(map[string]any{
			"topic":  env.topic,
			"name":   "race-complete.bin",
			"size":   len(payload),
			"mime":   "application/octet-stream",
			"sha256": shaHex(payload),
			"key":    fmt.Sprintf("race-del-comp-%d", iter),
		})
		r, resp := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(b), map[string]string{"Content-Type": "application/json"})
		if r.Code != http.StatusCreated {
			t.Fatalf("create comp iter %d: %d", iter, r.Code)
		}
		id := ctrlParams(resp)["id"].(string)
		if r, _ := env.doReq(env.alice, http.MethodPut, "/v0/file/chunked/"+id+"/0", bytes.NewReader(payload), map[string]string{"X-Chunk-SHA256": shaHex(payload)}); r.Code != http.StatusOK {
			t.Fatalf("put comp iter %d: %d", iter, r.Code)
		}

		var compCode, delCode int
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Go(func() {
			<-start
			res, _ := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/"+id+"/complete", nil, nil)
			compCode = res.Code
		})
		wg.Go(func() {
			<-start
			res, _ := env.doReq(env.alice, http.MethodDelete, "/v0/file/chunked/"+id, nil, nil)
			delCode = res.Code
		})
		close(start)
		wg.Wait()

		validPair := (compCode == http.StatusOK && delCode == http.StatusConflict) ||
			(compCode == http.StatusConflict && delCode == http.StatusOK)
		if !validPair {
			t.Fatalf("iter %d invalid race outcome: complete=%d delete=%d", iter, compCode, delCode)
		}
		if err := runChunkedGCOnce(24*time.Hour, time.Minute, 100); err != nil {
			t.Fatalf("GC comp iter %d: %v", iter, err)
		}
		if _, err := os.Stat(filepath.Join(env.uploadDir, ".chunked", id)); !os.IsNotExist(err) {
			t.Fatalf("staging dir remained after comp/cancel race iter %d", iter)
		}
	}
}
