package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/server/media"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/mock_store"
	"github.com/tinode/chat/server/store/types"
)

func TestResolveChunkedTopic(t *testing.T) {
	u1 := types.Uid(100)
	u2 := types.Uid(200)
	for _, tc := range []struct {
		raw      string
		want     string
		wantCode int
	}{
		{"", "", http.StatusBadRequest},
		{"badtopic", "", http.StatusBadRequest},
		{"me", "", http.StatusForbidden},
		{"fnd", "", http.StatusForbidden},
		{"sys", "", http.StatusForbidden},
		{"slf", u1.SlfName(), 0},
		{u1.SlfName(), u1.SlfName(), 0},
		{u2.SlfName(), "", http.StatusForbidden},
		{u1.UserId(), "", http.StatusForbidden},
		{u2.UserId(), u1.P2PName(u2), 0},
		{"usrINVALID", "", http.StatusBadRequest},
		{"grpAbc123", "grpAbc123", 0},
		{"chnAbc123", "grpAbc123", 0},
		{u1.P2PName(u2), u1.P2PName(u2), 0},
	} {
		got, code := resolveChunkedTopic(u1, tc.raw)
		if got != tc.want || code != tc.wantCode {
			t.Errorf("resolveChunkedTopic(%q) = (%q, %d), want (%q, %d)", tc.raw, got, code, tc.want, tc.wantCode)
		}
	}
}

func TestExpectedChunkSizeAndMimeDetection(t *testing.T) {
	u := &types.ChunkedUpload{Size: 10000, ChunkSize: 4096, Chunks: 3}
	if got := expectedChunkSize(u, 0); got != 4096 {
		t.Fatalf("chunk 0 got %d want 4096", got)
	}
	if got := expectedChunkSize(u, 1); got != 4096 {
		t.Fatalf("chunk 1 got %d want 4096", got)
	}
	if got := expectedChunkSize(u, 2); got != 1808 {
		t.Fatalf("chunk 2 got %d want 1808", got)
	}

	// PNG magic bytes win over client mime.
	pngHead := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 0}
	if got := detectUploadMimeType(pngHead, "application/octet-stream"); got != "image/png" {
		t.Fatalf("png mime got %q", got)
	}
	// Binary data falls back to allowlisted client mime.
	binHead := bytes.Repeat([]byte{0x00, 0x01, 0x02, 0x03}, 16)
	if got := detectUploadMimeType(binHead, "application/pdf"); got != "application/pdf" {
		t.Fatalf("pdf fallback got %q", got)
	}
	// Disallowed client mime falls back to application/octet-stream.
	if got := detectUploadMimeType(binHead, "evil/script"); got != "application/octet-stream" {
		t.Fatalf("evil mime got %q", got)
	}
}

func TestChunkedManagerDefaultsAndOptionsPreflight(t *testing.T) {
	m := newChunkedUploadManager(nil)
	if m.maxSize != defaultChunkedMaxSize || m.chunkSize != defaultChunkedChunkSize ||
		cap(m.chunkSem) != defaultChunkedMaxConcurrentChunks ||
		cap(m.mergeSem) != defaultChunkedMaxConcurrentMerges {
		t.Fatalf("unexpected defaults: %+v", m)
	}

	req := httptest.NewRequest(http.MethodOptions, "/v0/file/chunked/", nil)
	rec := httptest.NewRecorder()
	largeFileChunkedHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS without handler want 204, got %d", rec.Code)
	}
	_ = time.Second
}

type fakeChunkedMedia struct {
	media.Handler
	media.ChunkedHandler
}

type fakePlainMedia struct {
	media.Handler
}

func TestHelloMaxChunkedFileSize(t *testing.T) {
	oldStore := store.Store
	oldChunked := globals.chunkedUploads
	t.Cleanup(func() {
		store.Store = oldStore
		globals.chunkedUploads = oldChunked
	})

	runHello := func(mh media.Handler, mgr *chunkedUploadManager) map[string]any {
		ctrl := gomock.NewController(t)
		st := mock_store.NewMockPersistentStorageInterface(ctrl)
		st.EXPECT().GetAdapterName().Return("mysql").AnyTimes()
		st.EXPECT().GetMediaHandler().Return(mh).AnyTimes()
		store.Store = st
		globals.chunkedUploads = mgr

		sess := &Session{
			sid:      "hi-test",
			proto:    WEBSOCK,
			send:     make(chan any, 4),
			bkgTimer: time.NewTimer(time.Hour),
		}
		defer sess.bkgTimer.Stop()

		sess.hello(&ClientComMessage{
			Id:        "hi-1",
			Timestamp: types.TimeNow(),
			Hi:        &MsgClientHi{Version: currentVersion, UserAgent: "test/1.0"},
		})

		raw := <-sess.send
		msg, ok := raw.(*ServerComMessage)
		if !ok || msg.Ctrl == nil || msg.Ctrl.Code != http.StatusCreated {
			t.Fatalf("unexpected hello reply: %#v", raw)
		}
		params, _ := msg.Ctrl.Params.(map[string]any)
		return params
	}

	// Enabled with ChunkedHandler (fs) -> includes maxChunkedFileSize.
	params := runHello(&fakeChunkedMedia{}, newChunkedUploadManager(&chunkedMediaConfig{MaxSize: 67108864}))
	if got, ok := params["maxChunkedFileSize"].(int64); !ok || got != 67108864 {
		t.Fatalf("enabled fs want maxChunkedFileSize=67108864, got %#v (ok=%v)", params["maxChunkedFileSize"], ok)
	}

	// Disabled (nil manager) -> omits maxChunkedFileSize.
	params = runHello(&fakeChunkedMedia{}, nil)
	if _, exists := params["maxChunkedFileSize"]; exists {
		t.Fatalf("disabled should omit maxChunkedFileSize, got %#v", params["maxChunkedFileSize"])
	}

	// Unsupported media handler (non-fs) -> omits maxChunkedFileSize.
	params = runHello(&fakePlainMedia{}, newChunkedUploadManager(&chunkedMediaConfig{MaxSize: 67108864}))
	if _, exists := params["maxChunkedFileSize"]; exists {
		t.Fatalf("non-fs handler should omit maxChunkedFileSize, got %#v", params["maxChunkedFileSize"])
	}

	// Zero max_size -> omits maxChunkedFileSize.
	params = runHello(&fakeChunkedMedia{}, &chunkedUploadManager{maxSize: 0})
	if _, exists := params["maxChunkedFileSize"]; exists {
		t.Fatalf("zero max_size should omit maxChunkedFileSize, got %#v", params["maxChunkedFileSize"])
	}
}
