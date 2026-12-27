package notify

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"
)

// Only a new sample can replenish credit. A stalled sampler, even after
// a restart, cannot turn an old observation into unlimited writes.
type allowance struct {
	epoch int64
	until time.Time
	left  atomic.Int64
}
type budget struct{ current atomic.Pointer[allowance] }

func (b *budget) take(n int64) bool {
	a := b.current.Load()
	if a == nil || n < 1 || time.Now().After(a.until) {
		return false
	}
	for {
		left := a.left.Load()
		if left < n {
			return false
		}
		if a.left.CompareAndSwap(left, left-n) {
			return true
		}
	}
}
func (b *budget) replace(epoch, limit int64, ttl time.Duration) {
	if old := b.current.Load(); old != nil && old.epoch >= epoch {
		return
	}
	a := &allowance{epoch: epoch, until: time.Now().Add(ttl)}
	a.left.Store(limit)
	b.current.Store(a)
}

const (
	eventCap    = 262144
	taskCap     = 1048576
	eventWindow = 8192
	taskWindow  = 131072
)

// Share one bounded scan every ten seconds. A short READ COMMITTED
// transaction serializes only the sampler row, never message writers.
func (s *service) sample(ctx context.Context) (int64, map[string]int64, time.Duration, error) {
	var raw []byte
	var epoch, age int64
	const read = "SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01',createdat),TIMESTAMPDIFF(MICROSECOND,createdat,UTC_TIMESTAMP(3)),value FROM kvmeta WHERE `key`='notify:v1:stats'"
	err := s.db.QueryRowContext(ctx, read).Scan(&epoch, &age, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = s.db.ExecContext(ctx, "INSERT IGNORE INTO kvmeta (`key`,createdat,value) VALUES('notify:v1:stats','1970-01-01','{}')")
		age = 1e8
	}
	if err != nil {
		return 0, nil, 0, err
	}
	counts := map[string]int64{}
	if age < 0 || age >= 1e7 {
		tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return 0, nil, 0, err
		}
		defer tx.Rollback()
		if err = tx.QueryRowContext(ctx, read+" FOR UPDATE").Scan(&epoch, &age, &raw); err != nil {
			return 0, nil, 0, err
		}
		if age < 0 || age >= 1e7 {
			var n, old int64
			if err = tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(TIMESTAMPDIFF(SECOND,MIN(createdat),UTC_TIMESTAMP(3)),0) FROM notify_outbox WHERE canceled=0 AND publishedat IS NULL").Scan(&n, &old); err != nil {
				return 0, nil, 0, err
			}
			counts["unpublished"], counts["oldest_seconds"] = n, old
			if err = tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(TIMESTAMPDIFF(SECOND,MIN(publishedat),UTC_TIMESTAMP(3)),0) FROM notify_outbox WHERE plannedat IS NULL AND publishedat IS NOT NULL").Scan(&n, &old); err != nil {
				return 0, nil, 0, err
			}
			counts["unplanned"], counts["unplanned_seconds"] = n, old
			if err = tx.GetContext(ctx, &n, "SELECT COUNT(*) FROM notify_outbox"); err != nil {
				return 0, nil, 0, err
			}
			counts["events"] = n
			// READ COMMITTED takes a new snapshot per statement. Count every
			// state together so transitions cannot hide tasks or count them twice.
			var states []struct {
				State string
				N     int64
			}
			if err = tx.SelectContext(ctx, &states, "SELECT state,COUNT(*) AS n FROM notify_tasks GROUP BY state"); err != nil {
				return 0, nil, 0, err
			}
			for _, r := range states {
				counts[r.State] = r.N
				counts["tasks"] += r.N
			}
			if err = tx.GetContext(ctx, &old, "SELECT COALESCE(TIMESTAMPDIFF(SECOND,MIN(createdat),UTC_TIMESTAMP(3)),0) FROM notify_outbox WHERE purgeat IS NULL"); err != nil {
				return 0, nil, 0, err
			}
			counts["oldest_open_seconds"] = old
			raw, _ = json.Marshal(counts)
			if _, err = tx.ExecContext(ctx, "UPDATE kvmeta SET createdat=UTC_TIMESTAMP(3),value=? WHERE `key`='notify:v1:stats'", raw); err != nil {
				return 0, nil, 0, err
			}
			if err = tx.QueryRowContext(ctx, read).Scan(&epoch, &age, &raw); err != nil {
				return 0, nil, 0, err
			}
		}
		if err = tx.Commit(); err != nil {
			return 0, nil, 0, err
		}
	}
	if err = json.Unmarshal(raw, &counts); err != nil {
		return 0, nil, 0, err
	}
	return epoch, counts, 15*time.Second - time.Duration(age)*time.Microsecond, nil
}

func (s *service) refresh(parent context.Context) {
	s.refreshBudget(parent, false)
}

func (s *service) refreshBudget(parent context.Context, boot bool) {
	ctx, cancel := context.WithTimeout(parent, 4*time.Second)
	defer cancel()
	epoch, counts, ttl, err := s.sample(ctx)
	if err != nil {
		s.count("db_error", 1)
		return
	}
	for _, k := range []string{"unpublished", "oldest_seconds", "unplanned", "unplanned_seconds", "events", "tasks", "ready", "sending", "retry", "accepted", "skipped", "failed", "oldest_open_seconds"} {
		s.set(k, counts[k])
	}
	s.set("sample_epoch_seconds", epoch/1e6)
	b, name, limit := &s.events, "chat:"+s.node, min(int64(eventWindow), eventCap-counts["events"])
	if s.worker {
		s.taskSpace.Store(taskCap - counts["tasks"])
		b, name, limit = &s.tasks, "worker:"+s.node, min(int64(taskWindow), taskCap-counts["tasks"])
	}
	if old := b.current.Load(); old != nil && old.epoch >= epoch {
		return
	}
	// One issuance per stable slot and epoch even if a process keeps restarting.
	key := "notify:v1:grant:" + name
	_, err = s.db.ExecContext(ctx, "INSERT IGNORE INTO kvmeta (`key`,value) VALUES(?,0)", key)
	if err != nil {
		return
	}
	res, err := s.db.ExecContext(ctx, "UPDATE kvmeta SET value=? WHERE `key`=? AND CAST(value AS UNSIGNED)<?", epoch, key, epoch)
	if err != nil {
		return
	}
	if n, _ := res.RowsAffected(); n == 1 {
		b.replace(epoch, limit, ttl)
	} else if boot {
		// A restarted slot must not reuse credit from its previous process. Invalidate
		// that sample once for all nodes, then acquire a fresh grant before serving.
		if _, err = s.db.ExecContext(ctx, "UPDATE kvmeta SET createdat='1970-01-01' WHERE `key`='notify:v1:stats' AND TIMESTAMPDIFF(MICROSECOND,'1970-01-01',createdat)=?", epoch); err == nil {
			s.refreshBudget(parent, false)
		}
	}
}
