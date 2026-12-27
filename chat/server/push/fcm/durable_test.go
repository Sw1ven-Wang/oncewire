package fcm

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/push/common"
	t "github.com/tinode/chat/server/store/types"
	"golang.org/x/oauth2"
	fcmv1 "google.golang.org/api/fcm/v1"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

func TestDurableOutcomes(t *testing.T) {
	detail := func(status int, code string) error {
		return &googleapi.Error{Code: status, Details: []any{map[string]any{
			"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError", "errorCode": code,
		}}}
	}
	for _, c := range []struct {
		e      error
		retry  bool
		reason string
	}{
		{nil, false, ""},
		{errors.New("connection lost"), true, "network"},
		{&googleapi.Error{Code: 429, Header: http.Header{"Retry-After": []string{"90"}}}, true, "transient"},
		{&googleapi.Error{Code: 503}, true, "transient"},
		{&googleapi.Error{Code: 400}, false, "permanent"},
		{&googleapi.Error{Code: 401}, true, "provider_auth"},
		{&googleapi.Error{Code: 403}, true, "provider_auth"},
		{detail(401, common.ErrorThirdPartyAuth), true, "provider_auth"},
		{detail(403, "THIRD_PARTY_PERMISSION_DENIED"), true, "provider_auth"},
		{detail(403, common.ErrorSenderIDMismatch), false, "permanent"},
		{detail(400, common.ErrorInvalidArgument), false, "permanent"},
		{detail(404, "NEW_CODE"), true, "unknown"},
		{&googleapi.Error{Code: 404}, true, "unknown"},
		{&googleapi.Error{Code: 404, Details: []any{map[string]any{"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError", "errorCode": "UNREGISTERED"}}}, false, "unregistered"},
	} {
		o := classify(c.e)
		if o.Retry != c.retry || o.Reason != c.reason {
			t.Fatal(o)
		}
		if e, ok := c.e.(*googleapi.Error); ok && e.Code == 429 && o.After != 90*time.Second {
			t.Fatal(o)
		}
	}
}

// OAuth can fail before the FCM request is sent. In this case a 400
// describes the grant request and says nothing about the device payload.
func TestTokenRefreshErrors(t *testing.T) {
	for _, status := range []int{400, 401, 403} {
		token := &oauth2.RetrieveError{Response: &http.Response{StatusCode: status, Header: http.Header{"Retry-After": []string{"75"}}}}
		got := classify(&url.Error{Op: "Post", Err: token})
		if !got.Retry || got.Reason != "provider_auth" || got.After != 75*time.Second {
			t.Fatal(status, got)
		}
	}
}

type memoryTransport func(*http.Request) (*http.Response, error)

func (f memoryTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestIndividualDeviceDeliveries(test *testing.T) {
	var payloads []*fcmv1.Message
	transport := memoryTransport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		var body fcmv1.SendMessageRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			return nil, err
		}
		payloads = append(payloads, body.Message)
		code, response := 200, "{}"
		if len(payloads) == 1 {
			code, response = 503, `{"error":{"code":503,"message":"unavailable"}}`
		}
		return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(response))}, nil
	})
	api, err := fcmv1.NewService(test.Context(), option.WithHTTPClient(&http.Client{Transport: transport}))
	if err != nil {
		test.Fatal(err)
	}
	previous := handler
	defer func() { handler = previous }()
	cfg := &common.Config{Enabled: true}
	handler = Handler{v1: api, projectID: "local", delivery: &configType{Android: cfg, Apns: cfg}}
	from, to := t.Uid(1), t.Uid(2)
	badge := 9
	pl := push.Payload{What: push.ActMsg, From: from.UserId(), Topic: from.P2PName(to), SeqId: 4, Silent: true, Content: "example"}
	for i, platform := range []string{"android", "ios", "web"} {
		got := Deliver(test.Context(), "1-2/4", pl, to, t.DeviceDef{Platform: platform, DeviceId: platform}, &badge)
		if len(payloads) != i+1 || got.Retry != (i == 0) || i > 0 && got.Reason != "" {
			test.Fatal(i, got)
		}
		msg := payloads[i]
		if msg.Token != platform || msg.Data["topic"] != from.UserId() || msg.Data["event"] != "1-2/4" || msg.Data["unread"] != "9" || msg.Data["silent"] != "true" {
			test.Fatal("per-device fields", i)
		}
	}
	if a := payloads[0].Android; a == nil || a.Notification != nil {
		test.Fatal("audible android")
	}
	var p struct {
		Aps common.Aps `json:"aps"`
	}
	if err = json.Unmarshal(payloads[1].Apns.Payload, &p); err != nil || p.Aps.Badge == nil || *p.Aps.Badge != 9 || p.Aps.Alert != nil || p.Aps.Sound != nil {
		test.Fatal("audible ios or incorrect badge", err)
	}
}
