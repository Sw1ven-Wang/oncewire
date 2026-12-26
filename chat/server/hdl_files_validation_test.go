package main

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/tinode/chat/pbx"
	"github.com/tinode/chat/server/auth"
	"github.com/tinode/chat/server/auth/mock_auth"
	"github.com/tinode/chat/server/media"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/mock_store"
	"github.com/tinode/chat/server/store/types"
	"google.golang.org/grpc"
)

type validationDownloadStream struct {
	grpc.ServerStream
	response *pbx.FileDownResp
}

func (s *validationDownloadStream) Context() context.Context { return context.Background() }
func (s *validationDownloadStream) Send(resp *pbx.FileDownResp) error {
	s.response = resp
	return nil
}

type validationUploadStream struct {
	grpc.ServerStream
	request  *pbx.FileUpReq
	response *pbx.FileUpResp
}

func (s *validationUploadStream) Context() context.Context { return context.Background() }
func (s *validationUploadStream) Recv() (*pbx.FileUpReq, error) {
	if s.request == nil {
		return nil, io.EOF
	}
	req := s.request
	s.request = nil
	return req, nil
}
func (s *validationUploadStream) SendAndClose(resp *pbx.FileUpResp) error {
	s.response = resp
	return nil
}

func TestGrpcFilesWithoutAuthenticationDoNotPanic(t *testing.T) {
	oldStore, oldSessions := store.Store, globals.sessionStore
	t.Cleanup(func() { store.Store, globals.sessionStore = oldStore, oldSessions })
	globals.sessionStore = &SessionStore{sessCache: make(map[string]*Session)}
	storage := mock_store.NewMockPersistentStorageInterface(gomock.NewController(t))
	storage.EXPECT().GetMediaHandler().Return(nil).AnyTimes()
	store.Store = storage

	for _, tc := range []struct {
		name string
		auth *pbx.Auth
	}{
		{"missing", nil},
		{"empty", &pbx.Auth{}},
		// An empty scheme ignores the secret and takes the session fallback.
		{"missing scheme", &pbx.Auth{Secret: "not-base64!"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			down := &validationDownloadStream{}
			if err := (&grpcNodeServer{}).LargeFileServe(&pbx.FileDownReq{Id: "download", Auth: tc.auth}, down); err != nil {
				t.Fatal(err)
			}
			if down.response == nil || down.response.Code != 401 || down.response.Id != "download" {
				t.Fatalf("unexpected download response: %v", down.response)
			}
			up := &validationUploadStream{request: &pbx.FileUpReq{Id: "upload", Auth: tc.auth}}
			if err := (&grpcNodeServer{}).LargeFileReceive(up); err != nil {
				t.Fatal(err)
			}
			if up.response == nil || up.response.Code != 401 || up.response.Id != "upload" {
				t.Fatalf("unexpected upload response: %v", up.response)
			}
		})
	}
}

type validationRedirectMedia struct {
	media.Handler
	parses               int
	headerID, downloadID types.Uid
	direct               bool
}

func (m *validationRedirectMedia) GetIdFromUrl(string) types.Uid {
	m.parses++
	return 456
}

func (m *validationRedirectMedia) Download(fid types.Uid) (*types.FileDef, media.ReadSeekCloser, error) {
	m.downloadID = fid
	return nil, nil, types.ErrNotFound
}

func (m *validationRedirectMedia) Headers(_ string, _ *url.URL, _ http.Header, _ bool, fid types.Uid) (http.Header, int, error) {
	if m.direct {
		m.headerID = fid
		return nil, 0, nil
	}
	return http.Header{"Location": {"/file"}}, http.StatusTemporaryRedirect, nil
}

func TestGrpcFilesDelegateEmptySecretToAuthenticator(t *testing.T) {
	ctrl := gomock.NewController(t)
	oldStore, oldFiles := store.Store, store.Files
	t.Cleanup(func() { store.Store, store.Files = oldStore, oldFiles })
	files := mock_store.NewMockFilePersistenceInterface(ctrl)
	store.Files = files
	files.EXPECT().Get(types.Uid(456).String()).Return(&types.FileDef{User: types.Uid(123).String()}, nil).Times(2)
	files.EXPECT().Get(types.Uid(456).String()).Return(&types.FileDef{User: types.Uid(789).String()}, nil)
	storage := mock_store.NewMockPersistentStorageInterface(ctrl)
	handler := mock_auth.NewMockAuthHandler(ctrl)
	store.Store = storage
	storage.EXPECT().GetLogicalAuthHandler("custom").Return(handler).Times(4)
	// Whether an empty secret is acceptable is the authenticator's decision.
	handler.EXPECT().Authenticate(gomock.Len(0), "").Return(&auth.Rec{
		Uid: types.Uid(123), AuthLevel: auth.LevelAuth,
		Features: auth.FeatureValidated, State: types.StateOK,
	}, nil, nil).Times(4)
	mh := &validationRedirectMedia{}
	storage.EXPECT().GetMediaHandler().Return(mh).Times(4)

	credentials := &pbx.Auth{Scheme: "custom"}
	down := &validationDownloadStream{}
	if err := (&grpcNodeServer{}).LargeFileServe(&pbx.FileDownReq{Id: "download", Auth: credentials}, down); err != nil {
		t.Fatal(err)
	}
	if down.response == nil || down.response.Code != http.StatusTemporaryRedirect {
		t.Fatalf("empty secret was not delegated for download: %v", down.response)
	}
	mh.direct = true
	mh.parses = 0
	if err := (&grpcNodeServer{}).LargeFileServe(&pbx.FileDownReq{Id: "direct", Uri: "/v0/file/s/a%20b.png", Auth: credentials}, down); err != nil || down.response.Code != 404 || mh.parses != 1 || mh.headerID != 456 || mh.downloadID != 456 {
		t.Fatalf("download did not reuse authorized ID: %+v, %v", mh, err)
	}
	mh.direct = false
	if err := (&grpcNodeServer{}).LargeFileServe(&pbx.FileDownReq{Id: "denied", Auth: credentials}, down); err != nil || down.response.Code != 404 {
		t.Fatalf("unauthorized redirect: %v, %v", down.response, err)
	}
	up := &validationUploadStream{request: &pbx.FileUpReq{Id: "upload", Auth: credentials}}
	if err := (&grpcNodeServer{}).LargeFileReceive(up); err != nil {
		t.Fatal(err)
	}
	if up.response == nil || up.response.Code != http.StatusTemporaryRedirect {
		t.Fatalf("empty secret was not delegated for upload: %v", up.response)
	}
}

func TestFileAuthenticationWithoutSchemeUsesSession(t *testing.T) {
	oldSessions, oldUsers := globals.sessionStore, store.Users
	t.Cleanup(func() { globals.sessionStore, store.Users = oldSessions, oldUsers })
	uid := types.Uid(123)
	users := mock_store.NewMockUsersPersistenceInterface(gomock.NewController(t))
	users.EXPECT().Get(uid).Return(&types.User{State: types.StateOK}, nil).AnyTimes()
	store.Users = users
	globals.sessionStore = &SessionStore{sessCache: map[string]*Session{
		"known-session": {uid: uid, authLvl: auth.LevelAuth, proto: WEBSOCK},
	}}
	got, challenge, err := authFileRequest("", "ignored-not-base64!", "known-session", "")
	if err != nil || challenge != nil || got != uid {
		t.Fatalf("valid session fallback rejected: uid=%v challenge=%q err=%v", got, challenge, err)
	}
}
