//go:build mysql

package mysql

import (
	"encoding/json"
	"testing"
	"time"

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
	writes := []types.MessageWrite{groupWrite("timeout-before-01", "a"), groupWrite("timeout-before-02", "b")}
	a.MessageSaveBatch(writes)
	for i, w := range writes {
		if w.Err != nil || w.Result.Seq != i+1 {
			t.Fatal(i, w.Err, w.Result.Seq)
		}
	}
	// UpgradeDb uses Exec for DDL with no statement deadline. A slow DDL
	// must not be interrupted by the message writer's one-second timeout.
	if _, err := a.db.Exec("DO SLEEP(2.5)"); err != nil {
		t.Fatal("maintenance statement interrupted", err)
	}
	if a.db.Stats().InUse != 0 || a.db.Stats().MaxOpenConnections != 1 {
		t.Fatal("unexpected pool state")
	}
	checkMessageState(t, base, 2, 2, 0)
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
