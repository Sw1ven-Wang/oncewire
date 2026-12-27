//go:build mysql

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
)

// Both queries bind s to the requesting account. Channels share their group's
// messages and deletion log, but have a separate subscription.
const reader = `s.deletedat IS NULL AND INSTR(s.modewant,'J') AND INSTR(s.modegiven,'J')
 AND INSTR(s.modewant,'R') AND INSTR(s.modegiven,'R')`

const visible = `m.delid=0 AND m.deletedat IS NULL AND NOT EXISTS
 (SELECT 1 FROM dellog d WHERE d.topic=m.topic AND d.deletedfor=s.userid
 AND d.low<=m.seqid AND d.hi>m.seqid)`

// Limit visible rows inside each subscription before grouping by user or topic.
// No sort is needed, since only the cardinality matters.
const unreadSubs = ` FROM subscriptions s
 JOIN topics t ON t.name=IF(LEFT(s.topic,3)='chn',CONCAT('grp',SUBSTRING(s.topic,4)),s.topic)`

const unreadRows = ` LATERAL (
 SELECT m.seqid FROM messages m FORCE INDEX(messages_topic_seqid)
 WHERE m.topic=t.name AND m.seqid>s.readseqid AND m.` + "`from`" + `<>s.userid
 AND ` + visible + ` LIMIT 1000
 ) AS unread ON TRUE
 WHERE s.userid IN (?) AND t.state<>? AND (LEFT(s.topic,3)<>'chn' OR t.usebt=1)
 AND ` + reader

const unreadQuery = "SELECT s.userid, COUNT(*)" + unreadSubs + " JOIN" + unreadRows + " GROUP BY s.userid"

// A late count is of no use: clients do without it. Independent of the timeout
// of other queries, which is much longer.
const topicCountsTimeout = time.Second

// A single statement reads a single snapshot, so the count belongs to these
// positions. Topics without unread messages are included, but not the ones the
// user cannot read.
const topicCountsQuery = "SELECT /*+ MAX_EXECUTION_TIME(1000) */ s.topic," + chatInstance + ",COALESCE(t.seqid,0),COALESCE(s.readseqid,0),COUNT(unread.seqid)" +
	unreadSubs + " LEFT JOIN" + unreadRows

const fileAccessQuery = `SELECT EXISTS(SELECT 1 FROM fileuploads WHERE id=? AND userid=?)
 OR EXISTS(SELECT 1 FROM filemsglinks WHERE fileid=? AND (userid IS NOT NULL OR topic IS NOT NULL))
 OR EXISTS(SELECT 1 FROM filemsglinks f
 JOIN messages m ON m.id=f.msgid JOIN topics t ON t.name=m.topic
 JOIN subscriptions s ON s.userid=? AND (s.topic=m.topic OR
 (t.usebt=1 AND s.topic=CONCAT('chn',SUBSTRING(m.topic,4))))
 WHERE f.fileid=? AND t.state<>? AND ` + reader + ` AND ` + visible + `)`

// FileAccessible checks live references before conditional responses or redirects.
func (a *adapter) FileAccessible(fid, uid t.Uid) (bool, error) {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	f, u := store.DecodeUid(fid), store.DecodeUid(uid)
	var ok bool
	err := a.db.GetContext(ctx, &ok, fileAccessQuery, f, u, f, u, f, int(t.StateDeleted))
	return ok, err
}

// FileClaimAvatar links a finished upload without an uploader to a new account,
// unless any message or profile already references it. The exclusive row lock
// waits for pending links, which hold a shared foreign key lock on the upload,
// and read committed lets the check see the ones that were just committed.
func (a *adapter) FileClaimAvatar(uid, fid t.Uid) (bool, error) {
	ctx, cancel := a.getContextForTx()
	if cancel != nil {
		defer cancel()
	}
	tx, err := a.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	f := store.DecodeUid(fid)
	var free bool
	err = tx.GetContext(ctx, &free, "SELECT COALESCE(userid,0)=0 AND status=? FROM fileuploads WHERE id=? FOR UPDATE", t.UploadCompleted, f)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !free {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err = tx.GetContext(ctx, &free, "SELECT NOT EXISTS(SELECT 1 FROM filemsglinks WHERE fileid=?)", f); err != nil || !free {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO filemsglinks(createdat,fileid,userid) VALUES(?,?,?)", t.TimeNow(), f, store.DecodeUid(uid)); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// UnreadByTopic returns an account's badges, optionally for a single topic.
func (a *adapter) UnreadByTopic(uid t.Uid, topic string) (map[string]t.TopicCounts, error) {
	ctx, cancel := context.WithTimeout(context.Background(), topicCountsTimeout)
	defer cancel()
	query := topicCountsQuery
	args := []any{store.DecodeUid(uid), int(t.StateDeleted)}
	if topic != "" {
		query += " AND s.topic=?"
		args = append(args, topic)
	}
	rows, err := a.db.QueryContext(ctx, query+" GROUP BY s.topic,t.id,t.name,t.createdat,t.seqid,s.readseqid", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]t.TopicCounts)
	for rows.Next() {
		var name string
		var count t.TopicCounts
		if err := rows.Scan(&name, &count.Instance, &count.SeqId, &count.ReadSeqId, &count.Unread); err != nil {
			return nil, err
		}
		counts[name] = count
	}
	return counts, rows.Err()
}
