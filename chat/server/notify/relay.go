package notify

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jmoiron/sqlx"
	t "github.com/tinode/chat/server/store/types"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type event struct {
	ID       int64  `json:"id" db:"msgid"`
	Instance string `json:"instance"`
	Seq      int    `json:"seq" db:"seqid"`
}

type lease struct {
	key, token string
	renew      time.Time
}

func (s *service) own(ctx context.Context, l *lease) bool {
	if time.Now().Before(l.renew) {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if l.token == "" {
		if _, err := s.db.ExecContext(ctx, "INSERT IGNORE INTO kvmeta (`key`,createdat,value) VALUES(?,'1970-01-01','')", l.key); err != nil {
			return false
		}
		l.token = newID()
	}
	// Each ownership period has its own random fencing token.
	next := newID()
	res, err := s.db.ExecContext(ctx, "UPDATE kvmeta SET value=?,createdat=UTC_TIMESTAMP(3)+INTERVAL 6 SECOND WHERE `key`=? AND (createdat<=UTC_TIMESTAMP(3) OR value=?)", next, l.key, l.token)
	if err != nil {
		return false
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return false
	}
	l.token = next
	l.renew = time.Now().Add(2 * time.Second)
	return true
}

const held = "EXISTS (SELECT 1 FROM kvmeta WHERE `key`=? AND value=? AND createdat>UTC_TIMESTAMP(3))"

func (s *service) head(ctx context.Context, l lease, shard int) ([]event, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	start := time.Now()
	var rows []event
	// The topic lock makes message IDs strictly increasing within an
	// instance. Always start at the head: other topics may commit later.
	err := s.db.SelectContext(ctx, &rows, "SELECT msgid,instance,seqid FROM notify_outbox FORCE INDEX(pending) WHERE shard=? AND canceled=0 AND publishedat IS NULL AND "+held+" ORDER BY msgid LIMIT 128", shard, l.key, l.token)
	s.claimTime.Observe(time.Since(start).Seconds())
	return rows, err
}

func publishPrefix(rows []event, send func(event) error) ([]int64, error) {
	ids := make([]int64, 0, len(rows))
	for _, r := range rows {
		if err := send(r); err != nil {
			return ids, err
		}
		ids = append(ids, r.ID)
	}
	return ids, nil
}

func (s *service) mark(ctx context.Context, l lease, ids []int64) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	q, args, err := sqlx.In("UPDATE notify_outbox FORCE INDEX(PRIMARY) SET publishedat=UTC_TIMESTAMP(3) WHERE msgid IN (?) AND publishedat IS NULL AND canceled=0 AND "+held, ids, l.key, l.token)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx, q, args...)
	if err == nil {
		n, _ := res.RowsAffected()
		s.count("published", int(n))
	}
	return err
}

func (s *service) relay(ctx context.Context, shard int) {
	l := lease{key: fmt.Sprintf("notify:v1:lease:%d", shard)}
	var client *kgo.Client
	closeClient := func() {
		if client != nil {
			client.Close()
			client = nil
		}
	}
	defer closeClient()
	for ctx.Err() == nil {
		if !s.own(ctx, &l) {
			closeClient()
			sleep(ctx, 500*time.Millisecond)
			continue
		}
		// Coalesce light traffic into a single mark per shard per window.
		// Full batches and slow publishes need no additional delay.
		next := time.Now().Add(150 * time.Millisecond)
		rows, err := s.head(ctx, l, shard)
		if err != nil {
			s.count("db_error", 1)
			sleep(ctx, 200*time.Millisecond)
			continue
		}
		if len(rows) == 0 {
			sleep(ctx, time.Until(next))
			continue
		}
		if s.hooks.AfterClaim != nil {
			s.hooks.AfterClaim()
		}
		if client == nil {
			client, err = s.client(kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.AllowIdempotentProduceCancellation(), kgo.RecordDeliveryTimeout(3*time.Second), kgo.ProduceRequestTimeout(2*time.Second))
			if err != nil {
				s.count("kafka_error", 1)
				sleep(ctx, time.Second)
				continue
			}
		}
		// One outstanding record per shard. Once delivery is ambiguous, throw
		// away the producer before retrying. A new owner may repeat the prefix.
		ids, err := publishPrefix(rows, func(r event) error {
			if !s.own(ctx, &l) {
				return errors.New("lease lost")
			}
			raw, _ := json.Marshal(r)
			return client.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: int32(shard), Key: []byte(r.Instance), Value: raw}).FirstErr()
		})
		if len(ids) > 0 {
			if s.hooks.AfterPublish != nil {
				s.hooks.AfterPublish()
			}
			if e := s.mark(ctx, l, ids); e != nil {
				s.count("db_error", 1)
				sleep(ctx, 200*time.Millisecond)
			}
		}
		if err != nil {
			closeClient()
			s.count("kafka_error", 1)
			sleep(ctx, 250*time.Millisecond)
		} else if len(rows) < 128 {
			sleep(ctx, time.Until(next))
		}
	}
}

// Provisioning and offset inspection never share a producer connection.
// Lag is also measured when the consumer process is stopped.
func (s *service) monitorKafka(ctx context.Context) {
	client, err := s.client()
	if err != nil {
		return
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, 4*time.Second)
		topics, e := admin.ListTopics(call, topic)
		if e == nil {
			if d, ok := topics[topic]; !ok || d.Err != nil {
				_, e = admin.CreateTopic(call, t.NotificationShards, 1, nil, topic)
				if errors.Is(e, kerr.TopicAlreadyExists) {
					e = nil
				}
			} else if len(d.Partitions) != t.NotificationShards {
				e = errors.New("wrong partition count")
			}
		}
		if e == nil {
			var end kadm.ListedOffsets
			end, e = admin.ListEndOffsets(call, topic)
			if e == nil {
				var offsets kadm.OffsetResponses
				offsets, e = admin.FetchOffsetsForTopics(call, group, topic)
				if e == nil {
					var lag int64
					for p, x := range end[topic] {
						if x.Err != nil {
							e = x.Err
							break
						}
						offset := offsets[topic][p]
						if offset.Err != nil {
							e = offset.Err
							break
						}
						lag += max(int64(0), x.Offset-max(int64(0), offset.At))
					}
					if e == nil {
						s.set("lag", lag)
					}
				}
			}
		}
		cancel()
		if e != nil {
			s.set("lag", -1)
		}
		sleep(ctx, 3*time.Second)
	}
}

func (s *service) cleanup(ctx context.Context) {
	l := lease{key: "notify:v1:cleanup"}
	for sleep(ctx, 250*time.Millisecond) {
		if !s.own(ctx, &l) {
			sleep(ctx, time.Second)
			continue
		}
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		if err := s.sweep(call); err != nil {
			s.count("db_error", 1)
		}
		cancel()
	}
}

// Find candidates without locking a secondary index, then recheck them
// under primary-key locks. No future event can be held by a due-range scan.
func dueEvents(ctx context.Context, tx *sqlx.Tx, filter, order string) ([]int64, error) {
	var ids []int64
	if err := tx.SelectContext(ctx, &ids, "SELECT msgid FROM notify_outbox FORCE INDEX(expires) WHERE "+filter+" ORDER BY "+order+" LIMIT 500"); err != nil || len(ids) == 0 {
		return nil, err
	}
	q, args, _ := sqlx.In("SELECT msgid FROM notify_outbox FORCE INDEX(PRIMARY) WHERE msgid IN (?) AND "+filter+" ORDER BY msgid FOR UPDATE SKIP LOCKED", ids)
	var locked []int64
	err := tx.SelectContext(ctx, &locked, q, args...)
	return locked, err
}

func (s *service) sweep(ctx context.Context) error {
	tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	ids, err := dueEvents(ctx, tx, "purgeat IS NULL AND expiresat<=UTC_TIMESTAMP(3)", "expiresat")
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		for _, stmt := range []string{
			"UPDATE notify_tasks FORCE INDEX(PRIMARY) SET state='skipped',reason='expired',finishedat=UTC_TIMESTAMP(3) WHERE msgid IN (?) AND finishedat IS NULL",
			"UPDATE notify_outbox o FORCE INDEX(PRIMARY) SET reason='expired',canceled=1,plannedat=COALESCE(plannedat,UTC_TIMESTAMP(3)),purgeat=" + purgeTime + " WHERE o.msgid IN (?)",
		} {
			q, args, _ := sqlx.In(stmt, ids)
			if _, err = tx.ExecContext(ctx, q, args...); err != nil {
				return err
			}
		}
	}
	// Select the oldest due rows using the expiry index, then delete only
	// those primary keys. A single-table DELETE cannot take an index hint.
	purge, err := dueEvents(ctx, tx, "purgeat<=UTC_TIMESTAMP(3)", "purgeat")
	if err != nil {
		return err
	}
	if len(purge) > 0 {
		// Even FORCE INDEX on a multi-table DELETE can scan a small table.
		// Drive the join from the bounded list instead.
		keys, _ := json.Marshal(purge)
		if _, err = tx.ExecContext(ctx, `DELETE o FROM JSON_TABLE(?, '$[*]' COLUMNS(msgid INT PATH '$')) AS batch
 STRAIGHT_JOIN notify_outbox o FORCE INDEX(PRIMARY) USING(msgid)`, keys); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err == nil {
		s.count("expired", len(ids))
	}
	return err
}
