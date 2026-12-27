package notify

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/store"
	t "github.com/tinode/chat/server/store/types"
)

type Sender func(context.Context, string, push.Payload, t.Uid, t.DeviceDef, *int) push.Outcome

type task struct {
	MsgID, UserID int64
	Device        string
	Attempts      int
}
type result struct {
	task
	state, reason string
	delay         time.Duration
}

func retryDelay(attempt int, after time.Duration) time.Duration {
	limit := min(time.Minute, time.Second<<min(max(0, attempt-1), 6))
	return max(time.Second, after, limit/2+rand.N(limit/2))
}

// After consecutive provider failures admit at most ten probes a second
// per worker. A single slow request does not stall independent connections.
type throttle struct {
	sync.Mutex
	failures int
	next     time.Time
}

func (p *throttle) wait(ctx context.Context) bool {
	p.Lock()
	if p.failures < 3 {
		p.Unlock()
		return true
	}
	if p.next.Before(time.Now()) {
		p.next = time.Now()
	}
	d := time.Until(p.next)
	p.next = p.next.Add(100 * time.Millisecond)
	p.Unlock()
	return sleep(ctx, d)
}
func (p *throttle) observe(transient bool) {
	p.Lock()
	defer p.Unlock()
	if transient {
		p.failures++
	} else {
		p.failures = 0
		p.next = time.Time{}
	}
}

func (s *service) claim(ctx context.Context, state string, n int, owner string) ([]task, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var rows []task
	// Seek each status separately to avoid locking an entire filesort range.
	err = tx.SelectContext(ctx, &rows, `SELECT msgid,userid,device,attempts FROM notify_tasks FORCE INDEX(runnable)
 WHERE state=? AND due<=UTC_TIMESTAMP(3) ORDER BY due LIMIT ? FOR UPDATE SKIP LOCKED`, state, n)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	var pairs []string
	args := []any{owner}
	for _, r := range rows {
		pairs = append(pairs, "(?,?)")
		args = append(args, r.MsgID, r.Device)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE notify_tasks FORCE INDEX(PRIMARY) SET state='sending',due=UTC_TIMESTAMP(3)+INTERVAL 30 SECOND,owner=?,attempts=attempts+1
 WHERE (msgid,device) IN (`+strings.Join(pairs, ",")+")", args...); err != nil {
		return nil, err
	}
	return rows, tx.Commit()
}

func (s *service) dispatch(ctx context.Context) {
	var pace throttle
	states := []string{"ready", "retry", "sending"}
	for pos := 0; ctx.Err() == nil; pos++ {
		owner := newID()
		var rows []task
		for offset := range states {
			var err error
			rows, err = s.claim(ctx, states[(pos+offset)%len(states)], 32, owner)
			if err != nil {
				s.count("db_error", 1)
				break
			}
			if len(rows) > 0 {
				break
			}
		}
		if len(rows) == 0 {
			sleep(ctx, 60*time.Millisecond)
			continue
		}
		// The worker's adapter has its own connections. Badges use precisely the
		// same visible rows as ordinary group pushes, including own-message holes.
		users := make(map[t.Uid]bool)
		var ids []t.Uid
		for _, r := range rows {
			uid := store.EncodeUid(r.UserID)
			if !users[uid] {
				users[uid] = true
				ids = append(ids, uid)
			}
		}
		badges, err := s.store.UserUnreadCount(ids...)
		if err != nil {
			s.count("db_error", 1)
			continue
		}
		done := make(chan result, len(rows))
		slots := make(chan struct{}, 8)
		for _, r := range rows {
			slots <- struct{}{}
			go func() {
				defer func() { <-slots }()
				done <- s.deliver(ctx, &pace, owner, r, badges[store.EncodeUid(r.UserID)])
			}()
		}
		results := make([]result, 0, len(rows))
		for range rows {
			v := <-done
			if v.state != "" {
				results = append(results, v)
			}
		}
		if len(results) > 0 {
			call, cancel := context.WithTimeout(ctx, 3*time.Second)
			if err = s.complete(call, owner, results); err != nil {
				s.count("db_error", 1)
			}
			cancel()
		}
	}
}

func (s *service) deliver(ctx context.Context, p *throttle, owner string, r task, badge int) result {
	if !p.wait(ctx) {
		return result{}
	}
	call, cancel := context.WithTimeout(ctx, 2*time.Second)
	reason, silent, m, d, err := s.store.NotificationCheck(call, s.db, r.MsgID, r.Device, owner)
	cancel()
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			s.count("db_error", 1)
		}
		return result{} // let the claim expire
	}
	if reason != "" {
		return result{r, "skipped", reason, 0}
	}
	mime, _ := m.Head["mime"].(string)
	pl := push.Payload{What: push.ActMsg, Topic: m.Topic, From: t.ParseUid(m.From).UserId(), Silent: silent, SeqId: m.SeqId, Timestamp: m.CreatedAt, Content: m.Content, ContentType: mime}
	call, cancel = context.WithTimeout(ctx, 2*time.Second)
	outcome := s.send(call, fmt.Sprintf("%s/%d", m.Instance, m.SeqId), pl, store.EncodeUid(r.UserID), d, &badge)
	cancel()
	p.observe(outcome.Retry)
	if outcome.Retry {
		if outcome.Reason == "provider_auth" {
			s.count("provider_auth", 1)
		}
		return result{r, "retry", outcome.Reason, retryDelay(r.Attempts+1, outcome.After)}
	}
	if outcome.Reason == "unregistered" {
		// Registration may have changed owners or tokens during the request.
		// Match the original token byte-for-byte even on case-insensitive tables.
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if _, err := s.db.ExecContext(call, "DELETE FROM devices WHERE hash=? AND userid=? AND deviceid=CAST(? AS BINARY)",
			r.Device, r.UserID, d.DeviceId); err != nil {
			s.count("db_error", 1)
			return result{r, "retry", "db_error", retryDelay(r.Attempts+1, 0)}
		}
		return result{r, "skipped", "unregistered", 0}
	}
	if outcome.Reason != "" {
		return result{r, "failed", outcome.Reason, 0}
	}
	return result{r, "accepted", "", 0}
}

// Retain failed tasks for investigation even if other devices expire later.
const purgeTime = `IF(
 EXISTS(SELECT 1 FROM notify_tasks q FORCE INDEX(PRIMARY) WHERE q.msgid=o.msgid AND q.state='failed'),
 UTC_TIMESTAMP(3)+INTERVAL 1 DAY,UTC_TIMESTAMP(3)+INTERVAL 2 MINUTE)`

func (s *service) complete(ctx context.Context, owner string, rows []result) error {
	tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	groups := map[string][]result{}
	var ids []int64
	for _, r := range rows {
		groups[r.state+"/"+r.reason] = append(groups[r.state+"/"+r.reason], r)
		ids = append(ids, r.MsgID)
	}
	// Lock parent rows first like the expiry sweep and overlapping workers.
	q, args, _ := sqlx.In("SELECT msgid FROM notify_outbox FORCE INDEX(PRIMARY) WHERE msgid IN (?) AND purgeat IS NULL ORDER BY msgid FOR UPDATE", ids)
	var locked []int64
	if err = tx.SelectContext(ctx, &locked, q, args...); err != nil {
		return err
	}
	if len(locked) == 0 {
		return nil // all results arrived after expiry, purge or another completion
	}
	counts := map[string]int{}
	for _, set := range groups {
		args := []any{set[0].state, set[0].reason}
		finished := "UTC_TIMESTAMP(3)"
		due := "due"
		if set[0].state == "retry" {
			finished = "NULL"
			due = "CASE"
			for _, r := range set {
				due += " WHEN msgid=? AND device=? THEN UTC_TIMESTAMP(3)+INTERVAL ? MICROSECOND"
				args = append(args, r.MsgID, r.Device, r.delay.Microseconds())
			}
			due += " ELSE due END"
		}
		args = append(args, owner)
		var pairs []string
		for _, r := range set {
			pairs = append(pairs, "(?,?)")
			args = append(args, r.MsgID, r.Device)
		}
		res, err := tx.ExecContext(ctx, "UPDATE notify_tasks FORCE INDEX(PRIMARY) SET state=?,reason=?,finishedat="+finished+",due="+due+",owner='' WHERE owner=? AND state='sending' AND (msgid,device) IN ("+strings.Join(pairs, ",")+")", args...)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		counts[set[0].state] += int(n)
	}
	q, args, _ = sqlx.In(`UPDATE notify_outbox o FORCE INDEX(PRIMARY) SET purgeat=`+purgeTime+`
 WHERE o.msgid IN (?) AND o.purgeat IS NULL
 AND (SELECT 1 FROM notify_tasks q FORCE INDEX(PRIMARY) WHERE q.msgid=o.msgid AND q.finishedat IS NULL LIMIT 1) IS NULL`, ids)
	if _, err = tx.ExecContext(ctx, q, args...); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	for k, n := range counts {
		s.count(k, n)
	}
	return nil
}
