package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/tinode/chat/server/notify"
	"github.com/tinode/chat/server/push/fcm"
	"github.com/tinode/chat/server/store"
)

// The worker has no chat listener or cluster membership and can be stopped
// without disconnecting a client. Its metrics are on the internal network.
func runNotificationWorker(cfg *configType) error {
	if err := store.Store.Open(1, cfg.Store); err != nil {
		return errors.New("worker database unavailable")
	}
	defer store.Store.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	sender := testNotificationSender()
	if sender == nil {
		if err := fcm.StartDelivery(cfg.Push); err != nil {
			return errors.New("invalid worker provider configuration")
		}
		sender = fcm.Deliver
	}
	reg := prometheus.NewRegistry()
	slot := os.Getenv("ONCEWIRE_NOTIFY_SLOT")
	if slot == "" {
		slot = "0"
	}
	if slot != "0" && slot != "1" {
		return errors.New("invalid worker slot")
	}
	stop, err := notify.Start(ctx, reg, store.Store.GetAdapter(), slot, sender, notificationHooks())
	if err != nil {
		return err
	}
	defer stop()
	srv := &http.Server{Addr: ":6061", Handler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), ReadHeaderTimeout: 5 * time.Second}
	defer srv.Close()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return nil
	}
}
