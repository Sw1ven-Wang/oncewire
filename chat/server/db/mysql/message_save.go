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

// MessageSaveTransactional uses the same transaction and per-message writes
// as a group batch. Attachments and unnumbered messages are singletons.
func (a *adapter) MessageSaveTransactional(msg *t.Message, fids []string, readBySender bool, key t.MessageDedupKey) (t.MessageSaveResult, error) {
	w := t.MessageWrite{Message: msg, Key: key, ReadBySender: readBySender}
	a.saveMessages([]messageWrite{{MessageWrite: &w}}, fids)
	return w.Result, w.Err
}

type messageWrite struct {
	*t.MessageWrite
	saved     t.Message // tentative ID and sequence, private to the attempt
	userID    int64
	skipped   bool // a specific row caused rollback; retry only its peers
	committed bool // this key was already committed before this transaction
}

// MessageSaveBatch writes already authorized, numbered text from one group.
func (a *adapter) MessageSaveBatch(messages []t.MessageWrite) {
	items := make([]messageWrite, len(messages))
	for i := range messages {
		w := &messages[i]
		if len(messages) > 16 || w.Message == nil || w.Message.Topic != messages[0].Message.Topic || w.Message.Instance != messages[0].Message.Instance || w.Key.ID == "" {
			for j := range messages {
				messages[j].Result, messages[j].Err = t.MessageSaveResult{}, t.ErrMalformed
			}
			return
		}
		items[i].MessageWrite = w
	}
	if len(items) > 0 {
		a.saveMessages(items, nil)
	}
}

var errIsolatedRow = errors.New("retry without rejected row")

func (a *adapter) saveMessages(items []messageWrite, fids []string) {
	for i := range items {
		w := &items[i]
		w.Message.InitTimes()
		w.userID = store.DecodeUid(t.ParseUid(w.Message.From))
	}
	// All attempts, including retries after an isolated row error, share the
	// batch deadline. A connection failure never turns into N single writes.
	var ctx context.Context
	if len(items) > 1 {
		var cancel context.CancelFunc
		ctx, cancel = a.getContextForTx()
		if cancel != nil {
			defer cancel()
		}
	}
	var err error
	for attempts := 0; ; {
		for i := range items {
			w := &items[i]
			if !w.skipped {
				w.committed = false
				w.saved = *w.Message
				w.Result, w.Err = t.MessageSaveResult{}, nil
			}
		}
		err = a.saveMessageAttempt(ctx, items, fids)
		if err == nil {
			for i := range items {
				w := &items[i]
				if w.Err == nil && !w.Result.Duplicate {
					*w.Message = w.saved
					w.Result.Seq, w.Result.CreatedAt = w.saved.SeqId, w.saved.CreatedAt
				}
			}
			return
		}
		if err == errIsolatedRow {
			continue
		}
		var myErr *ms.MySQLError
		if !errors.As(err, &myErr) || (myErr.Number != 1062 && myErr.Number != 1205 && myErr.Number != 1213) {
			break
		}
		attempts++
		if attempts >= 3 {
			// Preserve the legacy last lookup for a single numbered write.
			w := &items[0]
			if len(items) == 1 && w.Key.ID != "" && w.Message.Instance == "" {
				lookupCtx, stop := a.getContext()
				if stop != nil {
					defer stop()
				}
				if record, e := lookupMessageDedup(lookupCtx, a.db, w.Message.Topic, w.userID, w.Key.ID); e == nil {
					w.Result, w.Err = record.duplicate(w.Key)
					return
				}
			}
			break
		}
	}
	failWrites(items, err)
}

func failWrites(items []messageWrite, err error) {
	for i := range items {
		if !items[i].skipped && (!items[i].committed || errors.Is(err, t.ErrChatInstance)) {
			items[i].Result, items[i].Err = t.MessageSaveResult{}, err
		}
	}
}

// Only definite row-local errors may exclude one item and replay the rest.
func (w *messageWrite) isolate(err error) error {
	w.skipped = true
	w.Result, w.Err = t.MessageSaveResult{}, err
	return errIsolatedRow
}

func (a *adapter) saveMessageAttempt(ctx context.Context, items []messageWrite, fids []string) error {
	if ctx == nil {
		// Keep the original per-attempt timeout for the single-message path.
		var cancel context.CancelFunc
		ctx, cancel = a.getContextForTx()
		if cancel != nil {
			defer cancel()
		}
	}
	msg := items[0].Message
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
			return acquireErr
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
		return err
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
			return t.ErrNotFound
		}
		return err
	}
	if msg.Instance != "" && msg.Instance != actual {
		return t.ErrChatInstance
	}
	if state == t.StateDeleted {
		return t.ErrNotFound
	}

	committedThrough := seq
	var last *t.Message
	for i := range items {
		w := &items[i]
		if w.skipped {
			continue
		}
		w.Result, w.Err = writeMessage(ctx, tx, &w.saved, fids, w.userID, w.ReadBySender, w.Key, seq)
		if w.Err != nil {
			if errors.Is(w.Err, t.ErrMessageIDConflict) || w.Key.RejectNew != nil && errors.Is(w.Err, w.Key.RejectNew) {
				continue
			}
			var dbErr *ms.MySQLError
			if len(items) > 1 && errors.As(w.Err, &dbErr) {
				switch dbErr.Number {
				case 1048, 1366, 1406, 1452: // null, invalid or overlong data, missing FK
					return w.isolate(w.Err)
				}
			}
			return w.Err
		}
		// A record above the original watermark belongs to this attempt.
		// A retry of an older record survives rollback of the new messages.
		w.committed = w.Result.Duplicate && w.Result.Seq <= committedThrough
		if !w.Result.Duplicate {
			seq = w.saved.SeqId
			last = &w.saved
		}
	}
	if last == nil {
		return nil
	}
	if _, err = tx.ExecContext(ctx, "UPDATE topics SET seqid=?,touchedat=? WHERE name=?", last.SeqId, last.CreatedAt, last.Topic); err != nil {
		return err
	}
	for i := range items {
		w := &items[i]
		if w.Err == nil && !w.Result.Duplicate {
			if err = beforeMessageCommit(w.Key.ID); err != nil {
				if len(items) > 1 {
					return w.isolate(err)
				}
				return err
			}
		}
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
		for i := range items {
			w := &items[i]
			if w.Err == nil && !w.Result.Duplicate {
				if err = afterMessageCommit(w.Key.ID); err != nil {
					break
				}
			}
		}
	}
	if err != nil {
		// Never resubmit an ambiguous commit as a transient write failure.
		a.verifyMessageWrites(items, err)
	}
	return nil
}

// writeMessage runs under the topic lock. The same transaction sees keys
// inserted by preceding items, including duplicates and conflicting retries.
func writeMessage(ctx context.Context, tx *sqlx.Tx, msg *t.Message, fids []string, userID int64, readBySender bool, key t.MessageDedupKey, seq int) (t.MessageSaveResult, error) {
	var result t.MessageSaveResult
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
	return result, nil
}

func (a *adapter) verifyMessageCommit(msg *t.Message, userID int64, key t.MessageDedupKey, result t.MessageSaveResult, commitErr error) (t.MessageSaveResult, error) {
	w := t.MessageWrite{Message: msg, Key: key, Result: result}
	a.verifyMessageWrites([]messageWrite{{MessageWrite: &w, saved: *msg, userID: userID}}, commitErr)
	return w.Result, w.Err
}

// One fresh connection, one topic lock and one deadline for the entire
// verification. In particular an intra-batch duplicate is still tentative.
func (a *adapter) verifyMessageWrites(items []messageWrite, commitErr error) {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	fail := func(err error) {
		failWrites(items, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err))
	}
	db, err := sql.Open("mysql", a.dsn)
	if err != nil {
		fail(err)
		return
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		fail(err)
		return
	}
	defer tx.Rollback()
	var seq int
	var actual string
	msg := items[0].Message
	if err := tx.QueryRowContext(ctx, "SELECT seqid,"+chatInstance+" FROM topics t WHERE name=? FOR UPDATE", msg.Topic).Scan(&seq, &actual); err != nil {
		fail(err)
		return
	}
	if msg.Instance != "" && msg.Instance != actual {
		failWrites(items, t.ErrChatInstance)
		return
	}
	for i := range items {
		w := &items[i]
		if w.skipped {
			continue
		}
		result, err := verifyWrittenMessage(ctx, tx, &w.saved, w.userID, w.Key, w.Result, commitErr)
		if !w.committed || err == nil || errors.Is(err, t.ErrMessageIDConflict) {
			w.Result, w.Err = result, err
		}
	}
}

func verifyWrittenMessage(ctx context.Context, tx *sql.Tx, msg *t.Message, userID int64, key t.MessageDedupKey, result t.MessageSaveResult, commitErr error) (t.MessageSaveResult, error) {
	if err := verifyMessageFault(key.ID); err != nil {
		return t.MessageSaveResult{}, fmt.Errorf("message commit: %w (verification: %v)", commitErr, err)
	}
	if key.ID != "" {
		record, err := lookupMessageDedup(ctx, tx, msg.Topic, userID, key.ID)
		if err == nil {
			// The auto-increment ID remains on message tombstones. An identical
			// competing publish may have the same sequence but a different row ID.
			if !result.Duplicate && record.rowID != 0 && record.rowID == int64(msg.Uid()) && record.Seq == msg.SeqId && bytes.Equal(record.hash, key.Hash[:]) {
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
