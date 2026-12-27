//go:build mysql

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gh "github.com/gorilla/handlers"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

// lostReplies commits the change, then reports a failure once.
type lostReplies struct {
	store.ChunkedPersistenceInterface
	part, finish bool
}

var errLostReply = errors.New("connection lost")

func (s *lostReplies) PutPart(id string, uid types.Uid, part *types.ChunkPart, expires time.Time) (*types.ChunkedUpload, bool, error) {
	u, dup, err := s.ChunkedPersistenceInterface.PutPart(id, uid, part, expires)
	if err == nil && s.part {
		s.part = false
		return nil, false, errLostReply
	}
	return u, dup, err
}

func (s *lostReplies) FinishMerge(id string, epoch int, fd *types.FileDef, url string) (*types.ChunkedUpload, error) {
	u, err := s.ChunkedPersistenceInterface.FinishMerge(id, epoch, fd, url)
	if err == nil && s.finish {
		s.finish = false
		return nil, errLostReply
	}
	return u, err
}

// A change which has been committed must not lose its file because the
// reply from the database was lost.
func TestChunkedCommitWithLostReply(t *testing.T) {
	env := setupChunkedHTTPMySQL(t, &chunkedMediaConfig{MaxSize: 64 * 1024, ChunkSize: 4 * 1024})
	store.Chunked = &lostReplies{ChunkedPersistenceInterface: store.Chunked, part: true, finish: true}
	data := bytes.Repeat([]byte("L"), 2048)
	spec, _ := json.Marshal(map[string]any{"topic": env.topic, "name": "f.bin", "size": len(data), "mime": "", "sha256": shaHex(data), "key": "lost-reply-1"})
	r, resp := env.doReq(env.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(spec), nil)
	if r.Code != http.StatusCreated {
		t.Fatal("create", r.Code)
	}
	path := "/v0/file/chunked/" + ctrlParams(resp)["id"].(string)
	if r, _ := env.doReq(env.alice, http.MethodPut, path+"/0", bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)}); r.Code < 500 {
		t.Fatal("put with a lost reply", r.Code)
	}
	// The client may see the chunk in the list and never send it again.
	if r, _ := env.doReq(env.alice, http.MethodPost, path+"/complete", nil, nil); r.Code != http.StatusServiceUnavailable {
		t.Fatal("complete with a lost reply", r.Code, r.Body)
	}
	r, resp = env.doReq(env.alice, http.MethodPost, path+"/complete", nil, nil)
	if r.Code != http.StatusOK {
		t.Fatal("complete", r.Code, r.Body)
	}
	r, _ = env.doReq(env.alice, http.MethodGet, ctrlParams(resp)["url"].(string), nil, nil)
	if r.Code != http.StatusOK || !bytes.Equal(r.Body.Bytes(), data) {
		t.Fatal("download", r.Code, r.Body.Len())
	}
}

// begin creates a session with the given number of 4 KiB chunks.
func (e *chunkedTestEnv) begin(t *testing.T, key string, chunks int) (data []byte, path string, code int) {
	t.Helper()
	data = bytes.Repeat([]byte(key[:1]), chunks*4096)
	spec, _ := json.Marshal(map[string]any{"topic": e.topic, "name": "很长的文件名" + strings.Repeat("字", 200) + ".bin", "size": len(data), "sha256": shaHex(data), "key": key})
	r, resp := e.doReq(e.alice, http.MethodPost, "/v0/file/chunked/", bytes.NewReader(spec), nil)
	id, _ := ctrlParams(resp)["id"].(string)
	return data, "/v0/file/chunked/" + id, r.Code
}

func (e *chunkedTestEnv) put(path string, data []byte) int {
	r, _ := e.doReq(e.alice, http.MethodPut, path, bytes.NewReader(data), map[string]string{"X-Chunk-SHA256": shaHex(data)})
	return r.Code
}

func TestChunkedStorageProblems(t *testing.T) {
	env := setupChunkedHTTPMySQL(t, &chunkedMediaConfig{MaxSize: 64 * 1024, ChunkSize: 4096, MaxBytesPerUser: 4 * 4096})
	data, path, code := env.begin(t, "a-lost-chunk", 2)
	chunk := data[:4096]
	if code != http.StatusCreated || env.put(path+"/0", chunk) != 200 || env.put(path+"/1", chunk) != 200 {
		t.Fatal("upload", code)
	}
	dir := filepath.Join(env.uploadDir, ".chunked", filepath.Base(path))
	// Rejected content does not stay on the disk.
	if code := env.put(path+"/0", bytes.Repeat([]byte("x"), 4096)); code != http.StatusConflict {
		t.Fatal("other content", code)
	}
	if files, _ := os.ReadDir(dir); len(files) != 2 {
		t.Fatal("files after a conflict", files)
	}
	// A damaged and an absent file are requested again.
	for i, spoil := range []func(string) error{func(p string) error { return os.Truncate(p, 100) }, os.Remove} {
		if err := spoil(filepath.Join(dir, "chunk.1."+shaHex(chunk))); err != nil {
			t.Fatal(err)
		}
		r, resp := env.doReq(env.alice, http.MethodPost, path+"/complete", nil, nil)
		if missing, _ := ctrlParams(resp)["missing"].([]any); r.Code != http.StatusConflict || len(missing) != 1 || missing[0] != 1.0 {
			t.Fatal("complete without a file", i, r.Code, r.Body)
		}
		if code := env.put(path+"/1", chunk); code != 200 {
			t.Fatal("repeated chunk", code)
		}
	}
	// So is everything if the whole directory is gone.
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if r, _ := env.doReq(env.alice, http.MethodPost, path+"/complete", nil, nil); r.Code != http.StatusConflict {
			t.Fatal("complete without the directory", r.Code, r.Body)
		}
		if code := env.put(fmt.Sprint(path, "/", i), chunk); code != 200 {
			t.Fatal("repeated chunk", i, code)
		}
	}
	r, resp := env.doReq(env.alice, http.MethodPost, path+"/complete", nil, nil)
	if r.Code != 200 {
		t.Fatal("complete", r.Code, r.Body)
	}
	if strings.Contains(env.logBuf.String(), shaHex(chunk)) {
		t.Fatal("digest in the log")
	}
	// Nobody has sent the message, the file is collected.
	if err := store.Files.DeleteUnused(time.Now().Add(time.Hour), 10); err != nil {
		t.Fatal(err)
	}
	if r, _ := env.doReq(env.alice, http.MethodPost, path+"/complete", nil, nil); r.Code != http.StatusGone {
		t.Fatal("URL of a deleted file", r.Code, ctrlParams(resp))
	}

	// An abandoned session gives way, an active one does not.
	_, idle, _ := env.begin(t, "b-abandoned", 2)
	_, active, _ := env.begin(t, "c-in-progress", 2)
	if _, _, code := env.begin(t, "d-over-quota", 2); code != http.StatusTooManyRequests {
		t.Fatal("over the quota", code)
	}
	env.db.MustExec("UPDATE chunkuploads SET updatedat=updatedat - INTERVAL 11 MINUTE WHERE id=?", filepath.Base(idle))
	if _, _, code := env.begin(t, "d-over-quota", 2); code != http.StatusCreated {
		t.Fatal("abandoned session blocks", code)
	}
	if env.put(idle+"/0", bytes.Repeat([]byte("b"), 4096)) != http.StatusGone || env.put(active+"/0", bytes.Repeat([]byte("c"), 4096)) != 200 {
		t.Fatal("wrong session replaced")
	}
}

// A client which sends nothing must not keep the slots of the node.
func TestChunkedSlowBody(t *testing.T) {
	env := setupChunkedHTTPMySQL(t, &chunkedMediaConfig{MaxSize: 64 * 1024, ChunkSize: 4096})
	globals.chunkedUploads.chunkGrace = 500 * time.Millisecond
	_, path, _ := env.begin(t, "a-slow-client", 1)
	server := httptest.NewServer(gh.CompressHandler(env.mux))
	defer server.Close()
	codes := make(chan int, 6)
	for range 6 {
		go func() {
			body, w := io.Pipe()
			defer w.Close()
			req, _ := http.NewRequest(http.MethodPut, server.URL+path+"/0", body)
			req.ContentLength = 4096
			req.Header.Set("X-Tinode-APIKey", env.apiKey)
			req.Header.Set("X-Tinode-Auth", "testtoken "+base64.StdEncoding.EncodeToString([]byte(env.tokens[env.alice])))
			req.Header.Set("X-Chunk-SHA256", shaHex(nil))
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				codes <- 0
				return
			}
			resp.Body.Close()
			codes <- resp.StatusCode
		}()
	}
	count := map[int]int{}
	for range 6 {
		select {
		case code := <-codes:
			count[code]++
		case <-time.After(5 * time.Second):
			t.Fatal("slots are still taken", count)
		}
	}
	if count[http.StatusServiceUnavailable] != 2 || count[http.StatusRequestTimeout] != 4 {
		t.Fatal(count)
	}
	if n := len(globals.chunkedUploads.chunkSem); n != 0 || len(globals.chunkedUploads.userChunks) != 0 {
		t.Fatal("slots not returned", n)
	}
}
