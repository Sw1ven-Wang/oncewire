//go:build mysql

package mysql

import (
	"database/sql"
	"errors"

	ms "github.com/go-sql-driver/mysql"
	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
)

// MessageDeleteNumbered deletes messages like MessageDeleteList, but allocates the ID
// of the deletion itself and records it in the same transaction. Two nodes which both
// consider themselves the master of the topic cannot issue the same ID or move it back.
func (a *adapter) MessageDeleteNumbered(topic string, toDel *t.DelMessage) (int, error) {
	var lastErr error
	const maxAttempts = 3
	for range maxAttempts {
		// The ranges are recalculated from what is in the database.
		attempt := *toDel
		delID, err := a.deleteMessagesAttempt(topic, &attempt)
		if err == nil {
			toDel.SeqIdRanges = attempt.SeqIdRanges
			return delID, nil
		}
		var myErr *ms.MySQLError
		if !errors.As(err, &myErr) || (myErr.Number != 1205 && myErr.Number != 1213) {
			return 0, err
		}
		lastErr = err
	}
	return 0, lastErr
}

func (a *adapter) deleteMessagesAttempt(topic string, toDel *t.DelMessage) (int, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	// The topic is locked before anything else, same as when saving a message.
	var last, logged int
	err = tx.QueryRowContext(ctx, "SELECT COALESCE(delid,0) FROM topics WHERE name=? FOR UPDATE", topic).Scan(&last)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, t.ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	// The log may be ahead if an earlier version failed between its steps.
	if err := tx.GetContext(ctx, &logged, "SELECT COALESCE(MAX(delid),0) FROM dellog WHERE topic=?", topic); err != nil {
		return 0, err
	}
	toDel.DelId = max(last, logged) + 1

	if err := messageDeleteList(tx, topic, toDel); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE topics SET delid=? WHERE name=?", toDel.DelId, topic); err != nil {
		return 0, err
	}
	// Soft-deleting concerns one subscription, hard-deleting all of them.
	query, args := "UPDATE subscriptions SET delid=? WHERE topic=?", []any{toDel.DelId, topic}
	if toDel.DeletedFor != "" {
		query += " AND userid=?"
		args = append(args, store.DecodeUid(t.ParseUid(toDel.DeletedFor)))
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return 0, err
	}
	return toDel.DelId, tx.Commit()
}

// TopicCommittedSeqId reads the last sequence ID after waiting for transactions which
// are still saving messages to the topic, including those of a previous master.
func (a *adapter) TopicCommittedSeqId(topic string) (int, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var seq int
	err = tx.QueryRowContext(ctx, "SELECT seqid FROM topics WHERE name=? FOR UPDATE", topic).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}
