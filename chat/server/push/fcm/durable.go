package fcm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/push/common"
	t "github.com/tinode/chat/server/store/types"
	"golang.org/x/oauth2"
	fcmv1 "google.golang.org/api/fcm/v1"
	"google.golang.org/api/googleapi"
)

func classify(err error) push.Outcome {
	if err == nil {
		return push.Outcome{}
	}
	var api *googleapi.Error
	if !errors.As(err, &api) {
		// Token refresh can fail before the FCM endpoint sees this payload.
		var grant *oauth2.RetrieveError
		if errors.As(err, &grant) && grant.Response != nil {
			switch grant.Response.StatusCode {
			case 400, 401, 403:
				return retryOutcome("provider_auth", grant.Response.Header)
			}
		}
		return push.Outcome{Retry: true, Reason: "network"}
	}
	info, _ := common.DecodeGoogleApiError(api)
	// FCM details distinguish a sender mismatch from a service-wide 403.
	// Unknown errors keep their opportunity to recover until event expiry.
	reason := "unknown"
	switch code := info.FcmErrCode; {
	case code == common.ErrorUnregistered:
		return push.Outcome{Reason: "unregistered"}
	case code == common.ErrorSenderIDMismatch || code == common.ErrorInvalidArgument:
		return push.Outcome{Reason: "permanent"}
	case api.Code == 401 || api.Code == 403 || code == common.ErrorThirdPartyAuth || code == "THIRD_PARTY_PERMISSION_DENIED":
		reason = "provider_auth"
	case api.Code == 408 || api.Code == 429 || api.Code >= 500 ||
		code == common.ErrorQuotaExceeded || code == common.ErrorUnavailable || code == common.ErrorInternal:
		reason = "transient"
	case api.Code == 400 && code == common.ErrorUnspecified:
		// A malformed request can carry only google.rpc.BadRequest details.
		return push.Outcome{Reason: "permanent"}
	}
	return retryOutcome(reason, api.Header)
}

func retryOutcome(reason string, header http.Header) push.Outcome {
	var after time.Duration
	h := header.Get("Retry-After")
	if sec, e := strconv.ParseInt(h, 10, 32); e == nil {
		after = time.Duration(sec) * time.Second
	} else if at, e := http.ParseTime(h); e == nil {
		after = time.Until(at)
	}
	return push.Outcome{Reason: reason, Retry: true, After: after}
}

// StartDelivery configures the worker's synchronous one-device sender.
// Validation-only calls cannot count as provider acknowledgements.
func StartDelivery(raw json.RawMessage) error {
	var handlers []struct {
		Name   string
		Config json.RawMessage
	}
	if err := json.Unmarshal(raw, &handlers); err != nil {
		return err
	}
	for _, h := range handlers {
		if h.Name != "fcm" {
			continue
		}
		var cfg configType
		if err := json.Unmarshal(h.Config, &cfg); err != nil {
			return err
		}
		if !cfg.Enabled || cfg.DryRun {
			continue
		}
		if _, err := handler.Init(h.Config); err != nil {
			return err
		}
		handler.delivery = &cfg
		return nil
	}
	return errors.New("notification worker needs enabled FCM")
}

// Deliver returns an outcome only for this device. The next device is a
// distinct task even when this request times out or has invalid parameters.
func Deliver(ctx context.Context, event string, pl push.Payload, uid t.Uid, d t.DeviceDef, badge *int) push.Outcome {
	data, err := payloadToData(&pl)
	if err != nil {
		return push.Outcome{Reason: "invalid_payload"}
	}
	peer, err := t.P2PNameForUser(uid, pl.Topic)
	if err != nil {
		return push.Outcome{Reason: "invalid_topic"}
	}
	data["topic"], data["event"] = peer, event
	data["unread"] = strconv.Itoa(*badge)
	m := &fcmv1.Message{Token: d.DeviceId, Data: data}
	cfg := handler.delivery
	switch d.Platform {
	case "android":
		m.Android = androidNotificationConfig(pl.What, peer, data, cfg)
		if pl.Silent {
			m.Android.Notification = nil
		}
	case "ios":
		m.Apns = apnsNotificationConfig(pl.What, peer, data, badge, cfg)
		if pl.Silent {
			var p struct {
				Aps common.Aps `json:"aps"`
			}
			if json.Unmarshal(m.Apns.Payload, &p) != nil {
				return push.Outcome{Reason: "invalid_payload"}
			}
			p.Aps.Sound = nil
			m.Apns.Payload, _ = json.Marshal(p)
		}
	case "web":
		if cfg.Webpush != nil && cfg.Webpush.Enabled {
			m.Webpush = &fcmv1.WebpushConfig{}
		}
	}
	_, err = handler.v1.Projects.Messages.Send("projects/"+handler.projectID, &fcmv1.SendMessageRequest{Message: m}).Context(ctx).Do()
	return classify(err)
}
