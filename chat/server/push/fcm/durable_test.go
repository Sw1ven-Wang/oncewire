package fcm

import (
	"errors"
	"google.golang.org/api/googleapi"
	"net/http"
	"testing"
	"time"
)

func TestDurableOutcomes(t *testing.T) {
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
