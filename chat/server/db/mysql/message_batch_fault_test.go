//go:build mysql && faultinject

package mysql

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	ms "github.com/go-sql-driver/mysql"
	"github.com/tinode/chat/server/store/types"
)

func TestGroupBatchCommitFaults(t *testing.T) {
	a := messageDB(t)
	pre := "FAULTprecommit-" + a.dbName
	post := "FAULTcommiterr-" + a.dbName
	items := []types.MessageWrite{groupWrite(post, "a"), groupWrite(pre, "b"), groupWrite(post, "a"), groupWrite("batch-after-fault", "c")}
	a.MessageSaveBatch(items)
	for i, n := range []int{1, 0, 1, 2} {
		item := items[i]
		if (item.Err != nil) != (i == 1) || item.Result.Seq != n || item.Result.Duplicate != (i == 2) {
			t.Fatal(i, item.Result, item.Err)
		}
	}
	checkMessageState(t, a, 2, 2, 0)
	items = []types.MessageWrite{groupWrite("FAULTlost-"+a.dbName, "a"), groupWrite("batch-success-001", "b")}
	a.MessageSaveBatch(items)
	if items[0].Err == nil || items[1].Err != nil || items[1].Result.Seq != 4 || items[1].Result.Duplicate {
		t.Fatal(items)
	}
	checkMessageState(t, a, 4, 4, 0)
	retry := []types.MessageWrite{groupWrite(items[0].Key.ID, "a")}
	a.MessageSaveBatch(retry)
	if retry[0].Err != nil || !retry[0].Result.Duplicate || retry[0].Result.Seq != 3 {
		t.Fatal(retry)
	}
}

func TestGroupBatchOneVerificationConnection(t *testing.T) {
	a := messageDB(t)
	a.db.SetMaxOpenConns(1)
	items := make([]types.MessageWrite, 16)
	for i := range items {
		items[i] = groupWrite(fmt.Sprintf("FAULTcommiterr-%s-%02d", a.dbName, i), "same")
	}
	// Only the fresh verification pool uses this dialer. Other test sessions
	// on the same server cannot affect this count.
	cfg, err := ms.ParseDSN(a.dsn)
	if err != nil {
		t.Fatal(err)
	}
	network := cfg.Net
	cfg.Net = "verify-" + a.dbName
	var opens atomic.Int32
	ms.RegisterDialContext(cfg.Net, func(ctx context.Context, addr string) (net.Conn, error) {
		opens.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	})
	defer ms.DeregisterDialContext(cfg.Net)
	a.dsn = cfg.FormatDSN()
	a.MessageSaveBatch(items)
	for i, item := range items {
		if item.Err != nil || item.Result.Seq != i+1 || item.Result.Duplicate {
			t.Fatal(i, item.Result, item.Err)
		}
	}
	if opens.Load() != 1 {
		t.Fatal("verification connections", opens.Load())
	}
}
