//go:build mysql

package notify

import (
	"context"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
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

func TestRollingDelivery(t *testing.T) {
	s := testService(t)
	s.concurrency = 2
	s.store = testDeliveryStore{}
	s.db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due) VALUES(1,0,'a',UTC_TIMESTAMP(3))")
	ctx, cancel := context.WithCancel(t.Context())
	started, stopped := make(chan struct{}, 2), make(chan struct{})
	s.send = func(ctx context.Context, _ string, _ push.Payload, _ types.Uid, _ types.DeviceDef, _ *int) push.Outcome {
		started <- struct{}{}
		<-ctx.Done()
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
