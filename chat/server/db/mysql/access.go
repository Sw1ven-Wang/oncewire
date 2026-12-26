//go:build mysql

package mysql

import (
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
const unreadFrom = ` FROM subscriptions s
 JOIN topics t ON t.name=IF(LEFT(s.topic,3)='chn',CONCAT('grp',SUBSTRING(s.topic,4)),s.topic)
 JOIN LATERAL (
 SELECT m.seqid FROM messages m FORCE INDEX(messages_topic_seqid)
 WHERE m.topic=t.name AND m.seqid>s.readseqid AND m.` + "`from`" + `<>s.userid
 AND ` + visible + ` LIMIT 1000
 ) AS unread ON TRUE
 WHERE s.userid IN (?) AND t.state<>? AND (LEFT(s.topic,3)<>'chn' OR t.usebt=1)
 AND ` + reader

const unreadQuery = "SELECT s.userid, COUNT(*)" + unreadFrom + " GROUP BY s.userid"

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

// UnreadByTopic returns an account's badges, optionally for a single topic.
// Missing rows count as zero, including when the last unread item was deleted.
func (a *adapter) UnreadByTopic(uid t.Uid, topic string) (map[string]int, error) {
	ctx, cancel := a.getContext()
	if cancel != nil {
		defer cancel()
	}
	query := "SELECT s.topic,COUNT(*)" + unreadFrom
	args := []any{store.DecodeUid(uid), int(t.StateDeleted)}
	if topic != "" {
		query += " AND s.topic=?"
		args = append(args, topic)
	}
	rows, err := a.db.QueryContext(ctx, query+" GROUP BY s.topic", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int)
	for rows.Next() {
		var name string
		var count int
		if err := rows.Scan(&name, &count); err != nil {
			return nil, err
		}
		counts[name] = count
	}
	return counts, rows.Err()
}
