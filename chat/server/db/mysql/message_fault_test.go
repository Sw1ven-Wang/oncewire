//go:build mysql && faultinject

package mysql

import (
	"errors"
	"os"
	"os/exec"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/tinode/chat/server/store"
)

func TestMessageCommitFaults(t *testing.T) {
	a := messageDB(t)
	fid := store.EncodeUid(2).String()
	id := "FAULTprecommit-" + a.dbName
	if _, err := saveTestMessage(a, id, "hello", fid); err == nil {
		t.Fatal("expected precommit failure")
	}
	checkMessageState(t, a, 0, 0, 0)
	if result, err := saveTestMessage(a, id, "hello", fid); err != nil || result.Duplicate || result.Seq != 1 {
		t.Fatal(result, err)
	}
	checkMessageState(t, a, 1, 1, 1)
	id = "FAULTcommiterr-" + a.dbName
	if result, err := saveTestMessage(a, id, "hello", fid); err != nil || result.Duplicate || result.Seq != 2 || !result.MarkedRead {
		t.Fatal(result, err)
	}
	if result, err := saveTestMessage(a, id, "hello", fid); err != nil || !result.Duplicate || result.Seq != 2 {
		t.Fatal(result, err)
	}
	checkMessageState(t, a, 2, 2, 2)
}

func TestMessageExit(t *testing.T) {
	const id = "FAULTexit-1234567890"
	if dsn := os.Getenv("TINODE_TEST_EXIT_CHILD_DSN"); dsn != "" {
		initMessageUIDs(t)
		db, err := sqlx.Connect("mysql", dsn)
		if err != nil {
			t.Fatal(err)
		}
		_, err = saveTestMessage(&adapter{db: db, dsn: dsn}, id, "hello")
		t.Fatalf("expected exit at commit, got %v", err)
	}
	a := messageDB(t)
	cmd := exec.Command(os.Args[0], "-test.run=^TestMessageExit$")
	cmd.Env = append(os.Environ(), "TINODE_TEST_EXIT_CHILD_DSN="+a.dsn)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 3 {
		t.Fatalf("child: %v %s", err, out)
	}
	if result, err := saveTestMessage(a, id, "hello"); err != nil || !result.Duplicate || result.Seq != 1 {
		t.Fatal(result, err)
	}
	checkMessageState(t, a, 1, 1, 0)
}
