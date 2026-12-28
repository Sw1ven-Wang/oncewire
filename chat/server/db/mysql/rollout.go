//go:build mysql

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Administrative progress only. The publisher keeps the last 256 transitions.
const createRollouts = `CREATE TABLE IF NOT EXISTS cluster_rollouts(
 id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
 runid CHAR(32) NOT NULL,
 phase VARCHAR(16) NOT NULL,
 step TINYINT UNSIGNED NOT NULL,
 source VARCHAR(64) NOT NULL,
 target VARCHAR(64) NOT NULL,
 oldfloor TINYINT UNSIGNED NOT NULL,
 newfloor TINYINT UNSIGNED NOT NULL,
 startedms BIGINT NOT NULL,
 changedat DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB`

// The advisory lock and DDL belong to the same MySQL connection. DDL commits
// independently. A failed job may leave the empty table but never half of
// the new version declaration.
func (a *adapter) expand119() error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := a.db.Connx(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var locked int
	if err = conn.GetContext(ctx, &locked, "SELECT GET_LOCK(CONCAT('roll:', LEFT(SHA2(DATABASE(),256),48)),0)"); err != nil || locked != 1 {
		return errors.New("database migration lock unavailable")
	}
	defer conn.ExecContext(context.Background(), "DO RELEASE_LOCK(CONCAT('roll:', LEFT(SHA2(DATABASE(),256),48)))")
	if _, err = conn.ExecContext(ctx, createRollouts); err != nil {
		return err
	}
	var shape string
	if err = conn.GetContext(ctx, &shape, `SELECT GROUP_CONCAT(CONCAT(column_name,':',column_type) ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='cluster_rollouts' AND is_nullable='NO' AND (column_name!='id' OR (column_key='PRI' AND extra='auto_increment'))`); err != nil {
		return err
	}
	if shape != "id:bigint unsigned,runid:char(32),phase:varchar(16),step:tinyint unsigned,source:varchar(64),target:varchar(64),oldfloor:tinyint unsigned,newfloor:tinyint unsigned,startedms:bigint,changedat:datetime(3)" {
		return errors.New("unexpected cluster_rollouts schema")
	}
	tx, err := conn.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version, floor int
	if err = tx.GetContext(ctx, &version, "SELECT value FROM kvmeta WHERE `key`='version' FOR UPDATE"); err != nil || version != 119 {
		return errors.New("database changed during migration")
	}
	err = tx.GetContext(ctx, &floor, "SELECT value FROM kvmeta WHERE `key`='min_adapter' FOR UPDATE")
	switch {
	case err == sql.ErrNoRows:
		if _, err = tx.ExecContext(ctx, "INSERT INTO kvmeta(`key`,value) VALUES ('min_adapter','119')"); err != nil {
			return err
		}
	case err != nil || floor != 119:
		return errors.New("refusing to overwrite database compatibility floor")
	}
	if _, err = tx.ExecContext(ctx, "UPDATE kvmeta SET value='120' WHERE `key`='version'"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	a.version = 120
	return nil
}
