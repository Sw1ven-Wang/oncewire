//go:build faultinject

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tinode/chat/server/notify"
	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
)

// Arm barriers only by creating files inside the disposable test container.
func notificationHooks() notify.Hooks {
	pause := func(point string) func() {
		return func() {
			path := "/tmp/notify-" + point
			if _, err := os.Stat(path + ".arm"); err != nil {
				return
			}
			if os.Rename(path+".arm", path+".hit") != nil {
				return
			}
			for {
				if _, err := os.Stat(path + ".hit"); err != nil {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
	}
	return notify.Hooks{AfterClaim: pause("claim"), AfterPublish: pause("published"), AfterPlan: pause("planned")}
}

type observation struct {
	Event      string `json:"event"`
	Silent     bool   `json:"silent"`
	Self       bool   `json:"self"`
	Legacy     bool   `json:"legacy"`
	Badge      *int   `json:"badge"`
	At         int64  `json:"at"`
	Result     string `json:"result"`
	AcceptedAt int64  `json:"accepted_at,omitempty"`
}

func testNotificationSender() notify.Sender {
	url := os.Getenv("ONCEWIRE_NOTIFY_TEST_URL")
	if url == "" {
		return nil
	}
	legacy := os.Getenv("ONCEWIRE_NOTIFY_ROLE") != "worker"
	idle := 12
	if !legacy {
		idle = 64
	}
	client := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: idle}}
	return func(ctx context.Context, id string, p push.Payload, u t.Uid, _ t.DeviceDef, badge *int) push.Outcome {
		body, _ := json.Marshal(observation{Event: id, Silent: p.Silent, Self: p.From == u.UserId(), Legacy: legacy, Badge: badge})
		req, err := http.NewRequestWithContext(ctx, "POST", url+"/deliver", bytes.NewReader(body))
		if err != nil {
			return push.Outcome{Reason: "invalid_url"}
		}
		resp, err := client.Do(req)
		if err != nil {
			return push.Outcome{Reason: "network", Retry: true}
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == 202 {
			return push.Outcome{}
		}
		if resp.StatusCode >= 500 || resp.StatusCode == 429 {
			return push.Outcome{Reason: "transient", Retry: true}
		}
		return push.Outcome{Reason: "permanent"}
	}
}

// The old experiment really goes through sendPush, usersUpdate and the
// bounded nonblocking push.Push channel. It does no retry of its own.
type legacyFixture struct{ input chan *push.Receipt }

func (f legacyFixture) Init(json.RawMessage) (bool, error) { return true, nil }
func (f legacyFixture) IsReady() bool                      { return true }
func (f legacyFixture) Push() chan<- *push.Receipt         { return f.input }
func (f legacyFixture) Channel() chan<- *push.ChannelReq   { return nil }
func (f legacyFixture) Stop()                              { close(f.input) }
func registerOldNotificationFixture() {
	send := testNotificationSender()
	if send == nil {
		return
	}
	f := legacyFixture{make(chan *push.Receipt, 8)}
	push.Register("fixture", f)
	go func() {
		for r := range f.input {
			if r.Payload.What != push.ActMsg {
				continue
			}
			for uid, recipient := range r.To {
				devices, _, err := store.Devices.GetAll(uid)
				if err != nil {
					continue
				}
				p := r.Payload
				p.Silent = p.Silent || recipient.Delivered > 0
				for _, d := range devices[uid] {
					send(context.Background(), fmt.Sprintf("%s/%d", p.Instance, p.SeqId), p, uid, d, recipient.Unread)
				}
			}
		}
	}()
}

func startNotificationFixture() bool {
	if os.Getenv("ONCEWIRE_NOTIFY_ROLE") == "inspect" {
		if notify.Inspect() != nil {
			os.Exit(2)
		}
		return true
	}
	if os.Getenv("ONCEWIRE_NOTIFY_ROLE") != "receiver" {
		return false
	}
	var mu sync.Mutex
	var rows []observation
	mode := "accepted"
	mux := http.NewServeMux()
	mux.HandleFunc("/mode/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch v := r.URL.Path[len("/mode/"):]; v {
		case "accepted", "transient", "permanent", "disconnect", "slow",
			"delay-20ms", "delay-60ms", "delay-120ms", "delay-240ms", "delay-500ms":
			mode = v
		case "clear":
			rows = nil
			mode = "accepted"
		default:
			w.WriteHeader(400)
		}
	})
	mux.HandleFunc("/records", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		snapshot := rows
		mu.Unlock()
		json.NewEncoder(w).Encode(snapshot)
	})
	mux.HandleFunc("/deliver", func(w http.ResponseWriter, r *http.Request) {
		var o observation
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&o) != nil {
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		o.At = time.Now().UnixMilli()
		o.Result = mode
		if delay, ok := strings.CutPrefix(mode, "delay-"); ok {
			mu.Unlock()
			wait, _ := time.ParseDuration(delay)
			time.Sleep(wait)
			o.AcceptedAt = time.Now().UnixMilli()
			mu.Lock()
		}
		rows = append(rows, o)
		mu.Unlock()
		switch o.Result {
		case "slow":
			time.Sleep(120 * time.Millisecond)
		case "transient":
			w.WriteHeader(503)
			return
		case "permanent":
			w.WriteHeader(400)
			return
		case "disconnect":
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		w.WriteHeader(202)
	})
	server := http.Server{Addr: ":6062", Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	if server.ListenAndServe() != nil {
		os.Exit(2)
	}
	return true
}
