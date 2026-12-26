package push

import (
	"encoding/json"
	"testing"
)

type fakeHandler struct{ ready bool }

func (h *fakeHandler) Init(json.RawMessage) (bool, error) { return h.ready, nil }
func (h *fakeHandler) IsReady() bool                      { return h.ready }
func (h *fakeHandler) Push() chan<- *Receipt              { return nil }
func (h *fakeHandler) Channel() chan<- *ChannelReq        { return nil }
func (h *fakeHandler) Stop()                              {}

func TestEnabled(t *testing.T) {
	old := handlers
	defer func() { handlers = old }()
	handlers = nil
	if Enabled() {
		t.Fatal("no handlers")
	}
	// Handlers register themselves at start whether configured or not.
	first, second := &fakeHandler{}, &fakeHandler{}
	Register("first", first)
	Register("second", second)
	if Enabled() {
		t.Fatal("no handler is configured")
	}
	second.ready = true
	if !Enabled() {
		t.Fatal("a configured handler is ignored")
	}
}
