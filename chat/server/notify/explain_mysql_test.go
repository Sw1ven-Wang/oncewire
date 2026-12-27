//go:build mysql

package notify

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	ms "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Capture the exact SQL passed to the driver, including expanded composite
// keys. ErrSkip makes database/sql prepare and execute it normally.
type capturedSQL struct {
	step, query string
	args        []any
}
type recorder struct {
	driver.Connector
	step string
	all  []capturedSQL
}
type recordingConn struct {
	driver.Conn
	r *recorder
}

func (r *recorder) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := r.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return recordingConn{c, r}, nil
}
func (c recordingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}
func (c recordingConn) record(q string, p []driver.NamedValue) {
	if !strings.Contains(q, "notify_") || strings.HasPrefix(q, "INSERT") {
		return
	}
	stmt := capturedSQL{step: c.r.step, query: q}
	for _, v := range p {
		stmt.args = append(stmt.args, v.Value)
	}
	c.r.all = append(c.r.all, stmt)
}
func (c recordingConn) ExecContext(_ context.Context, q string, p []driver.NamedValue) (driver.Result, error) {
	c.record(q, p)
	return nil, driver.ErrSkip
}
func (c recordingConn) QueryContext(_ context.Context, q string, p []driver.NamedValue) (driver.Rows, error) {
	c.record(q, p)
	return nil, driver.ErrSkip
}

const seedEvents = `INSERT INTO notify_outbox(msgid,instance,topic,sender,recipient,seqid,shard,online,createdat,expiresat)
 WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<?)
 SELECT i,'a','p2p',1,2,i,MOD(i,6),0,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)+INTERVAL 1 HOUR FROM seq`

// Hold the captured statements open after execution. A fresh outbox
// insert must still finish on a separate connection, even in the same shard.
func checkChatInsert(t *testing.T, db *sqlx.DB, queries []capturedSQL) {
	db.MustExec("DELETE FROM notify_outbox")
	db.MustExec(seedEvents, 1000)
	db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due) SELECT msgid,userid,hash,UTC_TIMESTAMP(3) FROM notify_outbox CROSS JOIN devices")
	for _, step := range []string{"mark", "plan", "claim", "complete", "sweep", "requeue"} {
		t.Run("insert_during_"+step, func(t *testing.T) {
			opts := &sql.TxOptions{Isolation: sql.LevelReadCommitted}
			switch step {
			case "mark":
				opts = nil // normal autocommit isolation, but hold the locks
				db.MustExec("UPDATE kvmeta SET createdat=UTC_TIMESTAMP(3)+INTERVAL 6 SECOND WHERE `key`='test-plan'")
			case "complete":
				db.MustExec("UPDATE notify_tasks SET state='sending',owner='worker'")
			case "sweep":
				db.MustExec("UPDATE notify_outbox SET expiresat=UTC_TIMESTAMP(3),purgeat=IF(msgid>500,UTC_TIMESTAMP(3),NULL)")
			case "requeue":
				db.MustExec("UPDATE notify_outbox SET expiresat=UTC_TIMESTAMP(3)+INTERVAL 1 HOUR,purgeat=NULL,publishedat='2025-01-01'")
			}
			tx, err := db.BeginTxx(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			var changed int64
			for _, x := range queries {
				if x.step != step {
					continue
				}
				res, err := tx.ExecContext(t.Context(), x.query, x.args...)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.HasPrefix(x.query, "SELECT") {
					n, _ := res.RowsAffected()
					changed += n
				}
			}
			if changed == 0 {
				t.Fatal("no locks exercised")
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			chat, err := db.BeginTxx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer chat.Rollback()
			_, err = chat.ExecContext(ctx, `INSERT INTO notify_outbox(msgid,instance,seqid,topic,sender,recipient,shard,online,createdat,expiresat)
 VALUES(1001,'a',1001,'p2p',1,2,0,0,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)+INTERVAL 1 HOUR)`)
			if err != nil {
				t.Fatal("chat insert waited for background", err)
			}
		})
	}
}

func TestNotificationPlans(t *testing.T) {
	if os.Getenv("NOTIFY_EXPLAIN") != "1" {
		t.Skip("set NOTIFY_EXPLAIN=1 for 100k-row plans")
	}
	s := testService(t)
	db := s.db
	cfg, err := ms.ParseDSN(os.Getenv("TEST_MYSQL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Get(&cfg.DBName, "SELECT DATABASE()"); err != nil {
		t.Fatal(err)
	}
	base, err := ms.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := &recorder{Connector: base}
	s.db = sqlx.NewDb(sql.OpenDB(r), "mysql")
	defer s.db.Close()
	ctx := t.Context()
	l := lease{key: "test-plan"}
	if !s.own(ctx, &l) {
		t.Fatal("lease")
	}
	db.MustExec("DELETE FROM notify_outbox")
	db.MustExec(seedEvents, 1000)
	var records []*kgo.Record
	var ids []int64
	for i := 1; i <= 128; i++ {
		ids = append(ids, int64(i))
		record, _ := json.Marshal(event{ID: int64(i), Instance: "a", Seq: i})
		records = append(records, &kgo.Record{Key: []byte("a"), Value: record})
	}
	r.step = "head"
	s.claimTime = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "head"})
	if _, err := s.head(ctx, l, 0); err != nil {
		t.Fatal(err)
	}
	r.step = "mark"
	if err = s.mark(ctx, l, ids); err != nil {
		t.Fatal(err)
	}
	r.step = "plan"
	if err = s.plan(ctx, records); err != nil {
		t.Fatal(err)
	}
	r.step = "claim"
	tasks, err := s.claim(ctx, "ready", 128, "worker")
	if err != nil || len(tasks) != 128 {
		t.Fatal("claim", len(tasks), err)
	}
	var results []result
	for _, row := range tasks {
		results = append(results, result{task: row, state: "retry", reason: "transient"})
	}
	r.step = "complete"
	if err = s.complete(ctx, results); err != nil {
		t.Fatal(err)
	}
	db.MustExec("UPDATE notify_outbox SET expiresat=UTC_TIMESTAMP(3)")
	db.MustExec("UPDATE notify_outbox SET purgeat=UTC_TIMESTAMP(3) WHERE msgid>500")
	r.step = "sweep"
	if err = s.sweep(ctx); err != nil {
		t.Fatal(err)
	}
	script, err := os.ReadFile("../../../scripts/requeue-notify.sh")
	if err != nil {
		t.Fatal(err)
	}
	_, q, ok := strings.Cut(string(script), "UPDATE (SELECT")
	if !ok {
		t.Fatal("missing requeue")
	}
	q, _, _ = strings.Cut(q, ";")
	r.all = append(r.all, capturedSQL{"requeue", "UPDATE (SELECT" + strings.NewReplacer("$stamp", "2026-01-01", "$cutoff", "2026-01-02").Replace(q), nil})
	checkChatInsert(t, db, r.all)
	db.SetMaxOpenConns(1)
	db.MustExec("SET SESSION cte_max_recursion_depth=100001")
	db.MustExec("DELETE FROM notify_outbox")
	for _, size := range []int{0, 32, 100000} {
		if size > 0 {
			db.MustExec("DELETE FROM notify_outbox")
			db.MustExec(seedEvents, size)
			db.MustExec("INSERT INTO notify_tasks(msgid,userid,device,due) SELECT msgid,1,'a',UTC_TIMESTAMP(3) FROM notify_outbox")
		}
		db.MustExec("ANALYZE TABLE notify_outbox, notify_tasks")
		for i, x := range r.all {
			rows, err := db.Queryx("EXPLAIN "+x.query, x.args...)
			if err != nil {
				t.Fatal(x.step, err)
			}
			for rows.Next() {
				m := map[string]any{}
				if err = rows.MapScan(m); err != nil {
					t.Fatal(err)
				}
				col := func(k string) string {
					v := m[k]
					if v == nil {
						return "-"
					}
					if b, ok := v.([]byte); ok {
						return string(b)
					}
					return fmt.Sprint(v)
				}
				switch col("table") {
				case "notify_outbox", "notify_tasks", "q", "o":
					locking := !strings.HasPrefix(x.query, "SELECT") || strings.Contains(x.query, "FOR UPDATE")
					if locking && (col("type") == "ALL" || col("type") == "index" || col("key") == "-") {
						t.Errorf("unbounded locking plan at %d rows for %s.%d", size, x.step, i)
					}
				}
				t.Logf("plan %d %s.%d %s %s %s %s %s %s", size, x.step, i, strings.Fields(x.query)[0], col("table"), col("type"), col("key"), col("rows"), col("Extra"))
			}
			if err = rows.Err(); err != nil {
				t.Fatal(err)
			}
			rows.Close()
		}
	}
}
