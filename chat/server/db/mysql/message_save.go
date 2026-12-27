//go:build mysql

package mysql

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	ms "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/publishstats"
	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
)

const createMessageDedupTable = `CREATE TABLE IF NOT EXISTS msgdedup(
	topic     CHAR(25) NOT NULL,
	userid    BIGINT NOT NULL,
	cmid      VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	seqid     INT NOT NULL,
	hash      BINARY(32) NOT NULL,
	createdat DATETIME(3) NOT NULL,
	PRIMARY KEY(topic, userid, cmid),
	FOREIGN KEY(topic) REFERENCES topics(name) ON DELETE CASCADE,
	FOREIGN KEY(userid) REFERENCES users(id) ON DELETE CASCADE
) ENGINE=InnoDB`

type messageDedupRecord struct {
	t.MessageSaveResult
	hash  []byte
	rowID int64
}

func (record messageDedupRecord) duplicate(key t.MessageDedupKey) (t.MessageSaveResult, error) {
	if !bytes.Equal(record.hash, key.Hash[:]) {
		return t.MessageSaveResult{}, t.ErrMessageIDConflict
	}
	record.Duplicate = true
	return record.MessageSaveResult, nil
}

type messageQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func lookupMessageDedup(ctx context.Context, db messageQueryer, topic string, userID int64, cmid string) (messageDedupRecord, error) {
	var record messageDedupRecord
	err := db.QueryRowContext(ctx, `SELECT d.seqid,d.hash,d.createdat,
		COALESCE(m.id,0),m.id IS NULL OR m.deletedat IS NOT NULL
		FROM msgdedup AS d LEFT JOIN messages AS m ON m.topic=d.topic AND m.seqid=d.seqid
		WHERE d.topic=? AND d.userid=? AND d.cmid=?`, topic, userID, cmid).
		Scan(&record.Seq, &record.hash, &record.CreatedAt, &record.rowID, &record.Deleted)
	return record, err
}

// MessageSaveTransactional allocates the sequence and writes the entire message
// on one connection. Only the caller that inserted the message may fan it out.
func (a *adapter) MessageSaveTransactional(msg *t.Message, fids []string, readBySender bool, key t.MessageDedupKey) (t.MessageSaveResult, error) {
	msg.InitTimes()
	userID := store.DecodeUid(t.ParseUid(msg.From))
	var lastErr error
	const maxAttempts = 3
	for range maxAttempts {
		saved := *msg
		result, err := a.saveMessageAttempt(&saved, fids, userID, readBySender, key)
		if err == nil {
			if !result.Duplicate {
				*msg = saved
				result.Seq, result.CreatedAt = saved.SeqId, saved.CreatedAt
			}
			return result, nil
		}
		var myErr *ms.MySQLError
		if !errors.As(err, &myErr) || (myErr.Number != 1062 && myErr.Number != 1205 && myErr.Number != 1213) {
			return t.MessageSaveResult{}, err
		}
		// The next transaction rechecks the committed key once it owns the topic lock.
		lastErr = err
	}
	if key.ID != "" && msg.Instance == "" {
		ctx, cancel := a.getContext()
		if cancel != nil {
			defer cancel()
		}
		if record, err := lookupMessageDedup(ctx, a.db, msg.Topic, userID, key.ID); err == nil {
			return record.duplicate(key)
		}
	}
	return t.MessageSaveResult{}, lastErr
}

func (a *adapter) saveMessageAttempt(msg *t.Message, fids []string, userID int64, readBySender bool, key t.MessageDedupKey) (t.MessageSaveResult, error) {
	var result t.MessageSaveResult
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	opts := &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	m := publishstats.Active.Load()
	var start time.Time
	var tx *sqlx.Tx
	var err error
	if m == nil {
		tx, err = a.db.BeginTxx(ctx, opts)
	} else {
		// BeginTxx on DB normally combines pool checkout and BEGIN.
		start = time.Now()
		conn, acquireErr := a.db.Connx(ctx)
		m.Conn.Observe(time.Since(start).Seconds())
		if acquireErr != nil {
			return result, acquireErr
		}
		start = time.Now()
		tx, err = conn.BeginTxx(ctx, opts)
		if errors.Is(err, driver.ErrBadConn) {
			// Let the pool retry a broken connection as DB.BeginTx would.
			conn.Close()
			tx, err = a.db.BeginTxx(ctx, opts)
		} else {
			defer conn.Close()
		}
		m.Begin.Observe(time.Since(start).Seconds())
	}
	if err != nil {
		return result, err
	}
	defer tx.Rollback()

	var seq int
	var state t.ObjState
	var actual string
	if m != nil {
		start = time.Now()
	}
	err = tx.QueryRowContext(ctx, "SELECT seqid,state,"+chatInstance+" FROM topics t WHERE name=? FOR UPDATE", msg.Topic).Scan(&seq, &state, &actual)
	if m != nil {
		m.Lock.Observe(time.Since(start).Seconds())
		start = time.Now()
	}
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return result, t.ErrNotFound
		}
		return result, err
	}
	if msg.Instance != "" && msg.Instance != actual {
		return result, t.ErrChatInstance
	}
	if state == t.StateDeleted {
		return result, t.ErrNotFound
	}
	if key.ID != "" {
		record, err := lookupMessageDedup(ctx, tx, msg.Topic, userID, key.ID)
		if err == nil {
			return record.duplicate(key)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return result, err
		}
	}
	if key.RejectNew != nil {
		return result, key.RejectNew
	}

	msg.SeqId = seq + 1
	if err := insertMessage(ctx, tx, msg); err != nil {
		return result, err
	}
	if key.ID != "" {
		if _, err := tx.ExecContext(ctx, "INSERT INTO msgdedup(topic,userid,cmid,seqid,hash,createdat) VALUES(?,?,?,?,?,?)",
			msg.Topic, userID, key.ID, msg.SeqId, key.Hash[:], msg.CreatedAt); err != nil {
			return result, err
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE topics SET seqid=?,touchedat=? WHERE name=?", msg.SeqId, msg.CreatedAt, msg.Topic); err != nil {
		return result, err
	}
	if len(fids) > 0 {
		seen := make(map[string]bool, len(fids))
		for _, fid := range fids {
			if seen[fid] {
				continue
			}
			seen[fid] = true
			// A guessed URL must not become readable by attaching it to
			// another topic. Check after dedup, before creating the new grant.
			f := store.DecodeUid(t.ParseUid(fid))
			var allowed bool
			if err := tx.GetContext(ctx, &allowed, fileAccessQuery, f, userID, f, userID, f, int(t.StateDeleted)); err != nil {
				return result, err
			}
			if !allowed {
				if key.ID != "" {
					return result, t.ErrAttachmentMissing
				}
				continue
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO filemsglinks(createdat,fileid,msgid) VALUES(?,?,?)",
				msg.CreatedAt, store.DecodeUid(t.ParseUid(fid)), int64(msg.Uid())); err != nil {
				var myErr *ms.MySQLError
				if errors.As(err, &myErr) && myErr.Number == 1452 {
					if key.ID != "" {
						return result, t.ErrAttachmentMissing
					}
					logs.Warn.Printf("topic[%s]: skipping missing attachment %q", msg.Topic, fid)
					continue
				}
				return result, fmt.Errorf("linking file %q: %w", fid, err)
			}
		}
	}
	if readBySender && userID != 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE subscriptions
			SET recvseqid=GREATEST(COALESCE(recvseqid,0),?),readseqid=GREATEST(COALESCE(readseqid,0),?)
			WHERE topic=? AND userid=?`, msg.SeqId, msg.SeqId, msg.Topic, userID); err != nil {
			return result, err
		}
		result.MarkedRead = true
	}
	if err := beforeMessageCommit(key.ID); err != nil {
		return result, err
	}
	if m != nil {
		m.Write.Observe(time.Since(start).Seconds())
		start = time.Now()
	}
	err = tx.Commit()
	if m != nil {
		m.Commit.Observe(time.Since(start).Seconds())
	}
	if err == nil {
		err = afterMessageCommit(key.ID)
	}
	if err != nil {
		return a.verifyMessageCommit(msg, userID, key, result, err)
	}
	return result, nil
}

func (a *adapter) verifyMessageCommit(msg *t.Message, userID int64, key t.MessageDedupKey, result t.MessageSaveResult, commitErr error) (t.MessageSaveResult, error) {
	if err := verifyMessageFault(key.ID); err != nil {
		return t.MessageSaveResult{}, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err)
	}
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	// An empty pool forces a new physical connection for commit verification.
	db, err := sql.Open("mysql", a.dsn)
	if err != nil {
		return t.MessageSaveResult{}, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err)
	}
	defer db.Close()

	// Wait for the original transaction to commit or roll back before looking
	// up its message. A consistent read alone can miss a pending commit.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return t.MessageSaveResult{}, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err)
	}
	defer tx.Rollback()
	var seq int
	var actual string
	if err := tx.QueryRowContext(ctx, "SELECT seqid,"+chatInstance+" FROM topics t WHERE name=? FOR UPDATE", msg.Topic).Scan(&seq, &actual); err != nil {
		return t.MessageSaveResult{}, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err)
	}

	if msg.Instance != "" && msg.Instance != actual {
		return t.MessageSaveResult{}, t.ErrChatInstance
	}
	if key.ID != "" {
		record, err := lookupMessageDedup(ctx, tx, msg.Topic, userID, key.ID)
		if err == nil {
			// The auto-increment ID remains on message tombstones. An identical
			// competing publish may have the same sequence but a different row ID.
			if record.rowID == int64(msg.Uid()) && record.Seq == msg.SeqId && bytes.Equal(record.hash, key.Hash[:]) {
				return result, nil
			}
			return record.duplicate(key)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return t.MessageSaveResult{}, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err)
		}
	} else {
		var rowID int64
		err := tx.QueryRowContext(ctx, "SELECT id FROM messages WHERE topic=? AND seqid=?", msg.Topic, msg.SeqId).Scan(&rowID)
		if err == nil && rowID == int64(msg.Uid()) {
			return result, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return t.MessageSaveResult{}, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err)
		}
	}
	return t.MessageSaveResult{}, fmt.Errorf("message commit: %w", commitErr)
}
