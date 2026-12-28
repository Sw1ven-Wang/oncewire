//go:build mysql

package mysql

import "testing"

func TestBridgeSchema(t *testing.T) {
	a := messageDB(t)
	if err := a.updateDbVersion(120); err != nil {
		t.Fatal(err)
	}
	a.db.MustExec("DELETE FROM kvmeta WHERE `key`='min_adapter'")
	if a.CheckDbVersion() == nil {
		t.Fatal("missing lower bound")
	}
	for _, v := range []string{"0", "118", "121", "invalid", "119"} {
		a.db.MustExec("REPLACE INTO kvmeta(`key`,value) VALUES ('min_adapter',?)", v)
		if ok := a.CheckDbVersion() == nil; ok != (v == "119") {
			t.Errorf("floor %s got %t", v, ok)
		}
	}
	if err := a.UpgradeDb(); err == nil && adpVersion == 119 {
		t.Log("compatible no-op")
	}
	var after int
	if err := a.db.Get(&after, "SELECT value FROM kvmeta WHERE `key`='version'"); err != nil || after != 120 {
		t.Fatal("downgrade", after, err)
	}
}
