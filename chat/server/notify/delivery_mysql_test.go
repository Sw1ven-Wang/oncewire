//go:build mysql

package notify

import (
	"context"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/tinode/chat/server/push"
	types "github.com/tinode/chat/server/store/types"
)

type testDeliveryStore struct{ Storage }

func (testDeliveryStore) NotificationCheck(context.Context, *sqlx.DB, int64, string, string) (string, bool, types.Message, types.DeviceDef, error) {
	return "", false, types.Message{}, types.DeviceDef{DeviceId: "one"}, nil
}

func (testDeliveryStore) UserUnreadCount(...types.Uid) (map[types.Uid]int, error) {
	return nil, nil
}

func TestUnregistered(t *testing.T) {
	for _, tc := range []struct {
		name, during string
		remaining    int
	}{
		{"remove", "", 0},
		{"replaced", "UPDATE devices SET deviceid='ONE' WHERE hash='a'", 1},
		{"transferred", "UPDATE devices SET userid=2 WHERE hash='a'", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testService(t)
			// Zero selects the store's no-ID mapping without server initialization.
			s.db.MustExec("UPDATE devices SET userid=0 WHERE hash='a'")
			s.db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due) VALUES(1,0,'a',UTC_TIMESTAMP(3))")
			s.store = testDeliveryStore{}
			s.send = func(context.Context, string, push.Payload, types.Uid, types.DeviceDef, *int) push.Outcome {
				if tc.during != "" {
					s.db.MustExec(tc.during)
				}
				return push.Outcome{Reason: "unregistered"}
			}
			rows, err := s.claim(t.Context(), "ready", 1, "owner")
			if err != nil || len(rows) != 1 {
				t.Fatal("claim", err)
			}
			r := s.deliver(t.Context(), &throttle{}, rows[0], 0)
			if err := s.complete(t.Context(), []result{r}); err != nil {
				t.Fatal(err)
			}
			var n int
			if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_tasks WHERE state='skipped' AND reason='unregistered' AND finishedat IS NOT NULL"); err != nil || n != 1 {
				t.Fatal("expected skipped task", n, err)
			}
			if err := s.db.Get(&n, "SELECT COUNT(*) FROM devices WHERE hash='a'"); err != nil || n != tc.remaining {
				t.Fatal("wrong device removed", n, err)
			}
		})
	}
}

func TestProviderAuthRecoveryAndExpiry(t *testing.T) {
	s := testService(t)
	s.store = testDeliveryStore{}
	reg := prometheus.NewRegistry()
	reg.MustRegister(s.counters)
	s.db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due,attempts) VALUES(1,0,'a',UTC_TIMESTAMP(3),50),(1,0,'b',UTC_TIMESTAMP(3),50)")
	s.send = func(context.Context, string, push.Payload, types.Uid, types.DeviceDef, *int) push.Outcome {
		return push.Outcome{Retry: true, Reason: "provider_auth"}
	}
	rows, err := s.claim(t.Context(), "ready", 2, "auth")
	if err != nil || len(rows) != 2 {
		t.Fatal("claim", err)
	}
	var results []result
	for _, r := range rows {
		results = append(results, s.deliver(t.Context(), &throttle{}, r, 0))
	}
	if err = s.complete(t.Context(), results); err != nil {
		t.Fatal(err)
	}
	var n int
	if err = s.db.Get(&n, "SELECT COUNT(*) FROM notify_tasks WHERE state='retry' AND reason='provider_auth' AND finishedat IS NULL AND due>UTC_TIMESTAMP(3)"); err != nil || n != 2 {
		t.Fatal("retry", n, err)
	}
	m, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	auth := float64(0)
	for _, family := range m {
		for _, metric := range family.GetMetric() {
			if metric.GetLabel()[0].GetValue() == "provider_auth" {
				auth = metric.GetCounter().GetValue()
			}
		}
	}
	if auth != 2 {
		t.Fatal("provider_auth count", auth)
	}
	s.db.MustExec("UPDATE notify_tasks SET due=UTC_TIMESTAMP(3)")
	s.send = func(context.Context, string, push.Payload, types.Uid, types.DeviceDef, *int) push.Outcome {
		return push.Outcome{}
	}
	rows, err = s.claim(t.Context(), "retry", 1, "fixed")
	if err != nil || len(rows) != 1 {
		t.Fatal("reclaim", err)
	}
	if err = s.complete(t.Context(), []result{s.deliver(t.Context(), &throttle{}, rows[0], 0)}); err != nil {
		t.Fatal(err)
	}
	s.db.MustExec("UPDATE notify_outbox SET expiresat=UTC_TIMESTAMP(3)")
	if err = s.sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	var states string
	if err = s.db.Get(&states, "SELECT GROUP_CONCAT(CONCAT(state,'/',reason) ORDER BY state) FROM notify_tasks"); err != nil || states != "accepted/,skipped/expired" {
		t.Fatal(states, err)
	}
}

func TestRollingDelivery(t *testing.T) {
	s := testService(t)
	s.concurrency = 2
	s.store = testDeliveryStore{}
	s.db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due) VALUES(1,0,'a',UTC_TIMESTAMP(3))")
	ctx, cancel := context.WithCancel(t.Context())
	started, stopped := make(chan struct{}, 2), make(chan struct{})
	release := make(chan struct{}, 1)
	s.send = func(ctx context.Context, _ string, _ push.Payload, _ types.Uid, _ types.DeviceDef, _ *int) push.Outcome {
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return push.Outcome{}
	}
	go func() { defer close(stopped); s.dispatch(ctx) }()
	defer func() { cancel(); <-stopped }()
	wait := func() {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("send stalled behind a previous request")
		}
	}
	wait()
	s.db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due) VALUES(1,0,'b',UTC_TIMESTAMP(3))")
	wait()
	s.db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due) VALUES(1,0,'c',UTC_TIMESTAMP(3))")
	select {
	case <-started:
		t.Fatal("exceeded concurrency")
	case <-time.After(150 * time.Millisecond):
	}
	release <- struct{}{}
	wait()
	cancel()
	<-stopped
	var n int
	if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_tasks WHERE state='accepted'"); err != nil || n != 3 {
		t.Fatal("mixed owners lost at shutdown", n, err)
	}
}

func TestMarkDuringChatInsert(t *testing.T) {
	s := testService(t)
	l := lease{key: "notify:v1:lease:0"}
	if !s.own(t.Context(), &l) {
		t.Fatal("lease")
	}
	const insert = "INSERT INTO notify_outbox(msgid,instance,topic,sender,recipient,seqid,shard,online,createdat,expiresat) "
	s.db.MustExec(insert + `WITH RECURSIVE seq(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM seq WHERE i<32)
 SELECT i,'a','p2p',1,2,i,0,0,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)+INTERVAL 1 HOUR FROM seq`)
	s.db.MustExec("ANALYZE TABLE notify_outbox")
	tx := s.db.MustBegin()
	defer tx.Rollback()
	tx.MustExec(insert + "VALUES(33,'b','p2p',3,4,1,1,0,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)+INTERVAL 1 HOUR)")
	var ids []int64
	for i := int64(1); i <= 32; i++ {
		ids = append(ids, i)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.mark(ctx, l, ids); err != nil {
		t.Fatal("mark blocked by unrelated chat insert", err)
	}
	var n int
	if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_outbox WHERE publishedat IS NOT NULL"); err != nil || n != 32 {
		t.Fatal(n, err)
	}
}
