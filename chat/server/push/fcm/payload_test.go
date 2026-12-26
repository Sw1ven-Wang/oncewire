package fcm

import (
	"encoding/json"
	"github.com/tinode/chat/server/push"
	"testing"
)

func TestOptionalBadge(t *testing.T) {
	for _, badge := range []*int{nil, new(0), new(1000)} {
		cfg := apnsNotificationConfig(push.ActRead, "grpTest", nil, badge, &configType{})
		var payload struct{ Aps map[string]any }
		if err := json.Unmarshal(cfg.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		value, ok := payload.Aps["badge"]
		if ok != (badge != nil) || ok && value != float64(*badge) {
			t.Fatal("unexpected badge", string(cfg.Payload))
		}
	}
}
