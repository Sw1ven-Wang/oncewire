package main

import (
	"testing"
	"time"
)

// A typo must never silently switch a cluster back to per-node limits.
func TestRateMode(t *testing.T) {
	limited(t, nil, nil)
	zero := 0
	conf := &limitsConfig{MaxInflightSaves: &zero, SaveLatencyHighMs: &zero}
	t.Setenv("ONCEWIRE_RATE_MODE", "redis")
	t.Setenv("ONCEWIRE_RATE_REDIS_ADDR", "")
	if err := limitsInit(conf); err == nil {
		t.Fatal("strict limiter without an address was accepted")
	}
	t.Setenv("ONCEWIRE_RATE_MODE", "other")
	if err := limitsInit(conf); err == nil {
		t.Fatal("unknown rate mode was accepted")
	}
}

func TestRateServiceDown(t *testing.T) {
	limited(t, nil, nil)
	t.Setenv("ONCEWIRE_RATE_MODE", "redis")
	t.Setenv("ONCEWIRE_RATE_REDIS_ADDR", "127.0.0.1:6597")
	zero := 0
	if err := limitsInit(&limitsConfig{MaxInflightSaves: &zero, SaveLatencyHighMs: &zero}); err != nil {
		t.Fatal(err)
	}
	s := test_makeSession(1)
	queue := make(chan *ClientComMessage, 1)
	s.subs = map[string]*Subscription{"grpTest": {broadcast: queue}}
	for range 5 {
		s.dispatchRaw([]byte(`{"pub":{"id":"1","topic":"grpTest","content":"hello"}}`))
		select {
		case <-queue:
			t.Fatal("published without checking quota")
		case reply := <-s.send:
			wait := retryAfter(t, reply.(*ServerComMessage).Ctrl, 503, "rate_unavailable")
			if wait < 1000 || wait > 3000 {
				t.Fatalf("unexpected backoff %d", wait)
			}
		case <-time.After(time.Second):
			t.Fatal("no reply")
		}
	}
}
