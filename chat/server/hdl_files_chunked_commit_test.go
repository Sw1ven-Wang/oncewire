package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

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
