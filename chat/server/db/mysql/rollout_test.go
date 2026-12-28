//go:build mysql

package mysql

import "testing"

func TestRolloutMigration(t *testing.T) {
	a := messageDB(t)
	for _, partial := range []bool{false, true} {
		if err := a.updateDbVersion(119); err != nil {
			t.Fatal(err)
		}
		if !partial {
			a.db.MustExec("DROP TABLE IF EXISTS cluster_rollouts")
		}
		a.db.MustExec("DELETE FROM kvmeta WHERE `key`='min_adapter'")
		if a.CheckDbVersion() == nil {
			t.Fatal("unexpanded schema accepted by new program")
		}
		if err := a.UpgradeDb(); err != nil {
			t.Fatal(err)
		}
		if v, err := a.GetDbVersion(); err != nil || v != 120 {
			t.Fatalf("version %d %v", v, err)
		}
		if err := a.CheckDbVersion(); err != nil {
			t.Fatal(err)
		}
		a.db.MustExec("SELECT id,runid,phase,step,source,target,oldfloor,newfloor,startedms FROM cluster_rollouts LIMIT 0")
	}
	// Keep all columns, nullability and the primary key intact. The schema
	// query must return a non-NULL shape that only the comparison rejects.
	a.db.MustExec("ALTER TABLE cluster_rollouts MODIFY step INT UNSIGNED NOT NULL")
	if err := a.updateDbVersion(119); err != nil {
		t.Fatal(err)
	}
	if a.UpgradeDb() == nil {
		t.Fatal("failed to validate previously created table")
	}
	if v, _ := a.GetDbVersion(); v != 119 {
		t.Fatal("published broken expansion")
	}
}
