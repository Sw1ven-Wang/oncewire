//go:build mysql

package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tinode/chat/server/publishstats"
)

type messageTx interface {
	messageQueryer
	sqlx.ExecerContext
	GetContext(context.Context, any, string, ...any) error
	Commit() error
	Rollback() error
}

// The driver does not watch the transaction context during Tx.Commit or
// Tx.Rollback. In batch mode execute both as cancellable statements on one
// pinned connection. Keep the shared pool, its limits and its DSN unchanged.
func (a *adapter) beginMessageTx(ctx context.Context, db *sqlx.DB, m *publishstats.Metrics) (messageTx, func(), error) {
	opts := &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	beginSingle := func() (messageTx, func(), error) {
		tx, err := db.BeginTxx(ctx, opts)
		if err != nil {
			return nil, nil, err
		}
		return tx, func() { tx.Rollback() }, nil
	}
	if a.groupBatchSize <= 1 && m == nil {
		return beginSingle()
	}

	var start time.Time
	if m != nil {
		start = time.Now()
	}
	conn, err := db.Connx(ctx)
	if m != nil {
		m.Conn.Observe(time.Since(start).Seconds())
	}
	if err != nil {
		return nil, nil, err
	}
	if m != nil {
		start = time.Now()
		defer func() { m.Begin.Observe(time.Since(start).Seconds()) }()
	}
	var tx messageTx
	if a.groupBatchSize > 1 {
		// SET TRANSACTION affects only the next transaction on this connection.
		if _, err = conn.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"); err == nil {
			_, err = conn.ExecContext(ctx, "START TRANSACTION")
		}
		if err != nil {
			discardMessageConn(conn)
		} else {
			tx = &boundedMessageTx{Conn: conn, ctx: ctx}
		}
	} else {
		tx, err = conn.BeginTxx(ctx, opts)
		if errors.Is(err, driver.ErrBadConn) {
			// Let the pool retry a broken connection as DB.BeginTx would.
			conn.Close()
			return beginSingle()
		}
	}
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	return tx, func() {
		tx.Rollback()
		conn.Close()
	}, nil
}

type boundedMessageTx struct {
	*sqlx.Conn
	ctx  context.Context
	done bool
}

func (tx *boundedMessageTx) Commit() error   { return tx.finish("COMMIT") }
func (tx *boundedMessageTx) Rollback() error { return tx.finish("ROLLBACK") }

func (tx *boundedMessageTx) finish(statement string) error {
	if tx.done {
		return sql.ErrTxDone
	}
	tx.done = true
	_, err := tx.ExecContext(tx.ctx, statement)
	if err != nil {
		discardMessageConn(tx.Conn)
	}
	return err
}

// Cancellation before the driver sends a command can leave an open
// transaction or a pending isolation setting. Never return it to the pool.
func discardMessageConn(conn *sqlx.Conn) {
	conn.Raw(func(any) error { return driver.ErrBadConn })
}
