//go:build mysql

package mysql

import (
	"context"
	"encoding/json"
	"net"
	"sync/atomic"
	"testing"
	"time"

	ms "github.com/go-sql-driver/mysql"
	"github.com/tinode/chat/server/store/types"
)

func openGroupWriter(t *testing.T, dsn string, size, timeout int) *adapter {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"dsn": dsn, "group_batch_size": size, "sql_timeout": timeout, "max_open_conns": 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	a := new(adapter)
	if err := a.Open(raw); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	return a
}

func TestGroupBatchMaintenanceTimeout(t *testing.T) {
	base := messageDB(t)
	a := openGroupWriter(t, base.dsn, 8, 1)
	// With one pooled connection this also checks the state of a connection
	// returned by a successful message transaction.
	var before, after int64
	if err := a.db.Get(&before, "SELECT CONNECTION_ID()"); err != nil {
		t.Fatal(err)
	}
	writes := []types.MessageWrite{groupWrite("timeout-before-01", "a"), groupWrite("timeout-before-02", "b")}
	a.MessageSaveBatch(writes)
	for i, w := range writes {
		if w.Err != nil || w.Result.Seq != i+1 {
			t.Fatal(i, w.Err, w.Result.Seq)
		}
	}
	if a.db.Stats().InUse != 0 || a.db.Stats().MaxOpenConnections != 1 {
		t.Fatal("unexpected pool state")
	}
	// UpgradeDb uses Exec for DDL with no statement deadline. A slow DDL
	// must not be interrupted by the message writer's one-second timeout.
	if _, err := a.db.Exec("DO SLEEP(2.5)"); err != nil {
		t.Fatal("maintenance statement interrupted", err)
	}
	if err := a.db.Get(&after, "SELECT CONNECTION_ID()"); err != nil || before != after {
		t.Fatal("connection was not reused", before, after, err)
	}
	checkMessageState(t, base, 2, 2, 0)
}

func TestGroupBatchUpgradeWaitsForDDL(t *testing.T) {
	base := messageDB(t)
	a := openGroupWriter(t, base.dsn, 8, 1)
	// Resume a 117 upgrade interrupted after creating the parent table.
	base.db.MustExec("DROP TABLE chunkparts")
	if err := a.updateDbVersion(117); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	lock, err := base.db.Connx(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if _, err = lock.ExecContext(ctx, "LOCK TABLES chunkuploads WRITE"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- a.UpgradeDb()
	}()
	t.Cleanup(func() { <-done })
	func() {
		defer lock.ExecContext(ctx, "UNLOCK TABLES")
		waitForMessageQuery(t, base, done, "CREATE TABLE IF NOT EXISTS chunk%")
		time.Sleep(1200 * time.Millisecond)
	}()
	if err := <-done; err != nil {
		t.Fatal("upgrade interrupted while waiting for the metadata lock", err)
	}
	if err := a.CheckDbVersion(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Exec("SELECT 1 FROM chunkparts LIMIT 1"); err != nil {
		t.Fatal(err)
	}
}

func TestGroupBatchLongTransaction(t *testing.T) {
	base := messageDB(t)
	a := openGroupWriter(t, base.dsn, 8, 2)
	ctx, cancel := a.getContextForTx()
	defer cancel()
	if a.txTimeout != 3*time.Second {
		t.Fatal("wrong transaction budget", a.txTimeout)
	}
	tx, err := a.db.BeginTxx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "DO SLEEP(2.3)"); err != nil {
		t.Fatal("non-message transaction lost part of its budget", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestGroupBatchDiscardCancelledTransaction(t *testing.T) {
	base := messageDB(t)
	a := openGroupWriter(t, base.dsn, 8, 1)
	var before, after int64
	func() {
		ctx, cancel := a.getContextForTx()
		defer cancel()
		tx, release, err := a.beginMessageTx(ctx, a.db, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if err := tx.GetContext(ctx, &before, "SELECT CONNECTION_ID()"); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE topics SET seqid=1 WHERE name='grpRetry'"); err != nil {
			t.Fatal(err)
		}
		// Cancellation before ROLLBACK means the driver may never see it.
		cancel()
	}()
	if a.db.Stats().InUse != 0 {
		t.Fatal("connection leak")
	}
	if err := a.db.Get(&after, "SELECT CONNECTION_ID()"); err != nil || before == after {
		t.Fatal("cancelled transaction returned to the pool", before, after, err)
	}
	checkMessageState(t, a, 0, 0, 0)
}

// Let the test server finish COMMIT, then hold back the reply until the
// client cancels the operation. Only the test's own first connection stalls.
type stalledCommitConn struct {
	net.Conn
	stall bool
	lost  *atomic.Bool
}

func (c *stalledCommitConn) Write(p []byte) (int, error) {
	// A COM_QUERY packet has a four-byte header and one command byte.
	if len(p) > 5 && p[4] == 3 && string(p[5:]) == "COMMIT" {
		c.stall = true
	}
	return c.Conn.Write(p)
}

func (c *stalledCommitConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.stall && n > 0 && err == nil {
		c.stall = false
		c.lost.Store(true)
		// Bound even a regression where the client never cancels.
		timer := time.AfterFunc(5*time.Second, func() { c.Conn.Close() })
		defer timer.Stop()
		return c.Conn.Read(p)
	}
	return n, err
}

func TestGroupBatchCommitDeadline(t *testing.T) {
	base := messageDB(t)
	cfg, err := ms.ParseDSN(base.dsn)
	if err != nil {
		t.Fatal(err)
	}
	network := cfg.Net
	cfg.Net = "commit-" + base.dbName
	var opens atomic.Int32
	var lost atomic.Bool
	ms.RegisterDialContext(cfg.Net, func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err == nil && opens.Add(1) == 1 {
			return &stalledCommitConn{Conn: conn, lost: &lost}, nil
		}
		return conn, err
	})
	defer ms.DeregisterDialContext(cfg.Net)
	a := openGroupWriter(t, cfg.FormatDSN(), 8, 1)
	items := []types.MessageWrite{groupWrite("timeout-commit-01", "a"), groupWrite("timeout-commit-02", "b")}
	start := time.Now()
	a.MessageSaveBatch(items)
	if elapsed := time.Since(start); !lost.Load() || elapsed < 800*time.Millisecond || elapsed > 3*time.Second {
		t.Fatal("commit did not end within its deadline", elapsed, lost.Load())
	}
	for i, w := range items {
		if w.Err != nil || w.Result.Duplicate || w.Result.Seq != i+1 {
			t.Fatal("unverified result", i, w.Err, w.Result)
		}
	}
	if opens.Load() != 2 || a.db.Stats().InUse != 0 {
		t.Fatal("expected one write and one shared verification connection", opens.Load())
	}
	checkMessageState(t, base, 2, 2, 0)
}
