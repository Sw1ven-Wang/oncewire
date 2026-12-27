//go:build mysql

package notify

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	ms "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/tinode/chat/server/logs"
	"github.com/twmb/franz-go/pkg/kgo"
)

func testService(t *testing.T) *service {
	t.Helper()
	logs.Init(io.Discard, "stdFlags")
	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_MYSQL_DSN is unset")
	}
	config, err := ms.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.DBName = ""
	admin, err := sqlx.Connect("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	config.DBName = fmt.Sprintf("notify_test_%d", time.Now().UnixNano())
	admin.MustExec("CREATE DATABASE " + config.DBName)
	t.Cleanup(func() { admin.MustExec("DROP DATABASE " + config.DBName); admin.Close() })
	db, err := sqlx.Connect("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	schema, err := os.ReadFile("../db/mysql/notify.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range strings.Split(string(schema), ";") {
		if strings.TrimSpace(sql) != "" {
			db.MustExec(sql)
		}
	}
	db.MustExec("CREATE TABLE kvmeta (`key` VARCHAR(64) PRIMARY KEY,createdat DATETIME(3),value TEXT)")
	db.MustExec("CREATE TABLE devices(hash CHAR(16) PRIMARY KEY,userid BIGINT,deviceid TEXT)")
	db.MustExec("INSERT INTO devices VALUES('a',1,'one'),('b',2,'two')")
	db.MustExec(`INSERT INTO notify_outbox(msgid,instance,topic,sender,recipient,seqid,shard,online,createdat,expiresat)
 VALUES(1,'a','p2p',1,2,1,0,0,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)+INTERVAL 6 HOUR)`)
	s := &service{db: db, worker: true, node: "0",
		gauges:   prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "g"}, []string{"kind"}),
		counters: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "c"}, []string{"result"})}
	s.refreshBudget(context.Background(), true)
	return s
}
func TestOverlappingWorkers(t *testing.T) {
	s := testService(t)
	ctx := context.Background()
	payload := &kgo.Record{Key: []byte("a"), Value: []byte(`{"instance":"a","id":1,"seq":1}`)}
	plan := func() {
		if err := s.plan(ctx, []*kgo.Record{payload, payload}); err != nil {
			t.Error(err)
		}
	}
	var wg sync.WaitGroup
	wg.Go(plan)
	wg.Go(plan)
	wg.Wait()
	s.db.MustExec("INSERT INTO devices VALUES('new',2,'later')")
	plan()
	var n int
	if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_tasks"); err != nil || n != 2 {
		t.Fatal("replanned", n, err)
	}
	got := make(chan task, 2)
	for _, owner := range []string{"first", "second"} {
		wg.Go(func() {
			rows, err := s.claim(ctx, "ready", 1, owner)
			if err != nil || len(rows) != 1 {
				t.Error("claim", err)
				return
			}
			got <- rows[0]
		})
	}
	wg.Wait()
	if len(got) != 2 || (<-got).Device == (<-got).Device {
		t.Fatal("not exclusive")
	}
	if rows, err := s.claim(ctx, "sending", 2, "third"); err != nil || len(rows) != 0 {
		t.Fatal("unexpired takeover", err)
	}
	s.db.MustExec("UPDATE notify_tasks SET due=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND")
	rows, err := s.claim(ctx, "sending", 2, "third")
	if err != nil || len(rows) != 2 {
		t.Fatal("expired takeover", err)
	}
	answers := []result{{task: rows[0], state: "accepted"}, {task: rows[1], state: "failed", reason: "permanent"}}
	for _, owner := range []string{"first", "second"} {
		stale := append([]result(nil), answers...)
		for i := range stale {
			stale[i].owner = owner
		}
		if err = s.complete(ctx, stale); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.db.Get(&n, "SELECT COUNT(*) FROM notify_tasks WHERE state='sending' AND owner='third'"); err != nil || n != 2 {
		t.Fatal("stale completion", n, err)
	}
	if err = s.complete(ctx, answers); err != nil {
		t.Fatal(err)
	}
	if err = s.db.Get(&n, "SELECT COUNT(*) FROM notify_outbox WHERE purgeat>UTC_TIMESTAMP(3)+INTERVAL 23 HOUR"); err != nil || n != 1 {
		t.Fatal("retention", n, err)
	}
	s.db.MustExec("UPDATE notify_outbox SET purgeat=UTC_TIMESTAMP(3)")
	if err = s.sweep(ctx); err != nil {
		t.Fatal(err)
	}
	plan()
	if err = s.db.Get(&n, "SELECT COUNT(*) FROM notify_tasks"); err != nil || n != 0 {
		t.Fatal("resurrected", n, err)
	}
}
func TestSamplerRebootAndExpiredLease(t *testing.T) {
	s := testService(t)
	ctx := context.Background()
	if !s.tasks.take(taskWindow) {
		t.Fatal("no initial grant")
	}
	s.refresh(ctx)
	if s.tasks.take(1) {
		t.Fatal("used a grant twice")
	}
	s.tasks = budget{}
	s.refreshBudget(ctx, true)
	if !s.tasks.take(1) {
		t.Fatal("fresh boot did not sample")
	}
	one, two := lease{key: "test-lease"}, lease{key: "test-lease"}
	if !s.own(ctx, &one) || s.own(ctx, &two) {
		t.Fatal("ownership")
	}
	s.db.MustExec("UPDATE kvmeta SET createdat=UTC_TIMESTAMP(3)-INTERVAL 10 SECOND WHERE `key`='test-lease'")
	if !s.own(ctx, &two) {
		t.Fatal("expired")
	}
	if err := s.mark(ctx, one, []int64{1}); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_outbox WHERE publishedat IS NULL"); err != nil || n != 1 {
		t.Fatal("fencing", n, err)
	}
	s.db.MustExec("UPDATE notify_outbox SET expiresat=UTC_TIMESTAMP(3)")
	if err := s.sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_outbox WHERE canceled=1 AND reason='expired'"); err != nil || n != 1 {
		t.Fatal("expiry", n, err)
	}
}

func TestTaskAdmissionAndBadInput(t *testing.T) {
	s := testService(t)
	ctx := t.Context()
	plan := func() error {
		return s.plan(ctx, []*kgo.Record{
			{Value: []byte("?")},
			{Key: []byte("a"), Value: []byte(`{"instance":"a","id":1,"seq":2}`)},
			{Key: []byte("a"), Value: []byte(`{"instance":"a","id":1,"seq":1}`)},
		})
	}
	// A spent local budget or a stale sample must not commit a partial fanout.
	if !s.tasks.take(taskWindow - 1) {
		t.Fatal("no credit")
	}
	if err := plan(); !errors.Is(err, errBudget) {
		t.Fatal("expected fresh sample", err)
	}
	s.tasks.replace(s.tasks.current.Load().epoch+1, taskWindow, -time.Second)
	if err := plan(); !errors.Is(err, errBudget) {
		t.Fatal("stale sample", err)
	}
	s.tasks.replace(s.tasks.current.Load().epoch+1, 1, time.Second)
	s.taskSpace.Store(1)
	if err := plan(); err != nil {
		t.Fatal(err)
	}
	var reason string
	if err := s.db.Get(&reason, "SELECT reason FROM notify_outbox WHERE plannedat IS NOT NULL AND purgeat IS NOT NULL"); err != nil || reason != "task_capacity" {
		t.Fatal("capacity record", reason, err)
	}
	var n int
	if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_tasks"); err != nil || n != 0 {
		t.Fatal("partial plan", n, err)
	}
}

func TestExpiryKeepsPriorFailure(t *testing.T) {
	s := testService(t)
	s.db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,state,due,finishedat) VALUES(1,1,'a','failed',UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)),(1,2,'b','retry',UTC_TIMESTAMP(3),NULL)")
	s.db.MustExec("UPDATE notify_outbox SET expiresat=UTC_TIMESTAMP(3)")
	if err := s.sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.db.Get(&n, "SELECT COUNT(*) FROM notify_outbox o JOIN notify_tasks q USING(msgid) WHERE o.purgeat>UTC_TIMESTAMP(3)+INTERVAL 23 HOUR AND (q.state='failed' OR q.reason='expired')"); err != nil || n != 2 {
		t.Fatal("failure lost at expiry", n, err)
	}
}
