//go:build mysql

package mysql

import (
	"context"
	_ "embed"
	"hash/crc32"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tinode/chat/server/db/common"
	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
)

//go:embed notify.sql
var notificationSchema string

func createNotificationTables(db sqlx.Execer) error {
	for _, stmt := range strings.Split(notificationSchema, ";") {
		if strings.TrimSpace(stmt) != "" {
			if _, err := db.Exec(stmt); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *adapter) upgradeNotifications() error {
	var exists int
	if err := a.db.Get(&exists, "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='messages' AND column_name='notifyroute'"); err != nil {
		return err
	}
	if exists == 0 {
		if _, err := a.db.Exec("ALTER TABLE messages ADD COLUMN notifyroute TINYINT NOT NULL DEFAULT 0, ALGORITHM=INSTANT"); err != nil {
			return err
		}
	}
	return createNotificationTables(a.db)
}

// ConfigureNotifications is called once before accepting traffic. The gate
// only reads local capacity information, never a row shared between topics.
func (a *adapter) ConfigureNotifications(admit func() bool, ttl time.Duration) {
	a.admitNotification = admit
	a.notificationTTL = ttl
}

func (a *adapter) NotificationPool() (*sqlx.DB, error) {
	return sqlx.Open("mysql", a.dsn)
}

func (a *adapter) notificationRecipient(msg *t.Message) int64 {
	msg.NotifyRoute = 0
	if a.admitNotification == nil {
		return 0
	}
	if _, ok := msg.Head["replace"]; ok {
		return 0
	}
	if _, ok := msg.Head["webrtc"]; ok {
		return 0
	}
	u, v, err := t.ParseP2P(msg.Topic)
	if err != nil || u.IsZero() || v.IsZero() || u == v {
		return 0
	}
	from := t.ParseUid(msg.From)
	if from == v {
		u, v = v, u
	}
	if u != from {
		return 0
	}
	if !a.admitNotification() {
		msg.NotifyRoute = 2
		return 0
	}
	msg.NotifyRoute = 1
	return store.DecodeUid(v)
}

func (a *adapter) enqueueNotification(ctx context.Context, tx messageTx, msg *t.Message, instance string, from, to int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO notify_outbox
 (msgid,instance,seqid,topic,sender,recipient,online,shard,createdat,expiresat)
 VALUES (?,?,?,?,?,?,?,?,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3)+INTERVAL ? SECOND)`,
		int64(msg.Uid()), instance, msg.SeqId, msg.Topic, from, to, msg.NotifyOnline, crc32.ChecksumIEEE([]byte(instance))%t.NotificationShards, int64(a.notificationTTL/time.Second))
	return err
}

// NotificationCheck uses the same predicates as history and badge reads.
// The caller runs it on an independent pool before every delivery attempt.
func (a *adapter) NotificationCheck(ctx context.Context, db *sqlx.DB, id int64, device, owner string) (string, bool, t.Message, t.DeviceDef, error) {
	var reason string
	var silent bool
	var m t.Message
	var d t.DeviceDef
	var from int64
	err := db.QueryRowContext(ctx, `SELECT CASE
 WHEN o.expiresat<=UTC_TIMESTAMP(3) THEN 'expired'
 WHEN t.id IS NULL OR `+chatInstance+`<>o.instance OR t.state<>0 THEN 'instance_changed'
 WHEN u.id IS NULL OR v.id IS NULL OR u.state<>0 OR v.state<>0 THEN 'account_gone'
 WHEN s.id IS NULL OR NOT COALESCE((`+reader+`),0) OR s.createdat>m.createdat THEN 'left'
 WHEN NOT COALESCE((INSTR(s.modewant,'P') AND INSTR(s.modegiven,'P')),0) THEN 'muted'
 WHEN m.id IS NULL OR m.id<>o.msgid OR NOT (`+visible+`) THEN 'recalled'
 WHEN s.userid<>o.sender AND s.readseqid>=o.seqid THEN 'read'
 WHEN d.id IS NULL THEN 'device_gone'
 ELSE '' END,
 (q.userid=o.sender OR o.online OR COALESCE(s.recvseqid,0)>=o.seqid),
 o.instance,o.topic,o.seqid,o.sender,o.createdat,m.head,m.content,COALESCE(d.deviceid,''),COALESCE(d.platform,'')
 FROM notify_tasks q JOIN notify_outbox o ON q.msgid=o.msgid
 LEFT JOIN topics t ON t.name=o.topic
 LEFT JOIN users u ON u.id=o.sender LEFT JOIN users v ON v.id=o.recipient
 LEFT JOIN subscriptions s ON s.topic=o.topic AND s.userid=q.userid
 LEFT JOIN messages m ON m.topic=o.topic AND m.seqid=o.seqid
 LEFT JOIN devices d ON d.hash=q.device AND d.userid=q.userid
 WHERE q.msgid=? AND q.device=? AND q.owner=? AND q.state='sending' AND q.due>UTC_TIMESTAMP(3) AND o.canceled=0`, id, device, owner).Scan(&reason, &silent, &m.Instance, &m.Topic, &m.SeqId, &from, &m.CreatedAt, &m.Head, &m.Content, &d.DeviceId, &d.Platform)
	if err == nil {
		m.From = store.EncodeUid(from).String()
		m.Content = common.FromJSON(m.Content)
	}
	return reason, silent, m, d, err
}
