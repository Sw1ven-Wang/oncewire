package notify

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/twmb/franz-go/pkg/kgo"
)

func (s *service) consume(ctx context.Context) {
	for ctx.Err() == nil {
		client, err := s.client(kgo.ConsumeTopics(topic), kgo.ConsumerGroup(group), kgo.DisableAutoCommit(),
			kgo.BlockRebalanceOnPoll(), kgo.SessionTimeout(9*time.Second), kgo.HeartbeatInterval(2*time.Second),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.FetchMinBytes(8<<10), kgo.FetchMaxWait(120*time.Millisecond))
		if err != nil {
			s.count("kafka_error", 1)
			sleep(ctx, time.Second)
			continue
		}
		s.poll(ctx, client)
		client.AllowRebalance()
		client.Close()
		sleep(ctx, 200*time.Millisecond)
	}
}

func (s *service) poll(ctx context.Context, client *kgo.Client) {
	for ctx.Err() == nil {
		batch := client.PollRecords(ctx, 128)
		records := batch.Records()
		if len(records) == 0 {
			client.AllowRebalance()
			if len(batch.Errors()) > 0 {
				sleep(ctx, 250*time.Millisecond)
			}
			continue
		}
		// Either all fetched positions are safe or none of them are advanced.
		for {
			call, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := s.plan(call, records)
			cancel()
			if err == nil {
				break
			}
			if !errors.Is(err, errBudget) {
				s.count("db_error", 1)
			}
			if !sleep(ctx, 300*time.Millisecond) {
				return
			}
		}
		if s.hooks.AfterPlan != nil {
			s.hooks.AfterPlan()
		}
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := client.CommitRecords(call, records...)
		cancel()
		client.AllowRebalance()
		if err != nil {
			s.count("kafka_error", 1)
			return
		}
	}
}

type candidate struct {
	event
	Sender, Recipient int64
	Planned, Expired  bool
}
type device struct {
	UserID int64
	Hash   string
}

var errBudget = errors.New("waiting for fresh budget")

func (s *service) plan(ctx context.Context, records []*kgo.Record) error {
	byID := map[int64][]event{}
	var ids []int64
	for _, r := range records {
		var v event
		if json.Unmarshal(r.Value, &v) != nil || v.ID <= 0 || v.Instance == "" || v.Seq <= 0 || v.Instance != string(r.Key) {
			s.bad("bad_record")
			continue
		}
		if len(byID[v.ID]) == 0 {
			ids = append(ids, v.ID)
		}
		byID[v.ID] = append(byID[v.ID], v)
	}
	if len(ids) == 0 {
		return nil
	}
	tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q, args, _ := sqlx.In(`SELECT msgid,instance,seqid,sender,recipient,plannedat IS NOT NULL AS planned,
 expiresat<=UTC_TIMESTAMP(3) AS expired FROM notify_outbox FORCE INDEX(PRIMARY) WHERE msgid IN (?) ORDER BY msgid FOR UPDATE`, ids)
	var rows []candidate
	if err = tx.SelectContext(ctx, &rows, q, args...); err != nil {
		return err
	}
	var fresh []candidate
	var users []int64
	for _, r := range rows {
		valid := false
		for _, value := range byID[r.ID] {
			if value != r.event {
				s.bad("bad_record")
				continue
			}
			if r.Planned || valid {
				s.count("replayed", 1)
				continue
			}
			valid = true
		}
		delete(byID, r.ID)
		if !valid {
			continue
		}
		fresh = append(fresh, r)
		users = append(users, r.Sender, r.Recipient)
	}
	for range byID {
		s.bad("missing")
	}
	if len(fresh) == 0 {
		return tx.Commit()
	}
	// Devices are frozen once for both parties, including sender devices.
	q, args, _ = sqlx.In("SELECT userid,hash FROM devices WHERE userid IN (?) AND deviceid<>''", users)
	var devices []device
	if err = tx.SelectContext(ctx, &devices, q, args...); err != nil {
		return err
	}
	targets := map[int64][]device{}
	for _, d := range devices {
		targets[d.UserID] = append(targets[d.UserID], d)
	}
	// A local window can be consumed while the table still has room.
	// Wait for the next measurement instead of dropping an entire recovery burst.
	var required int64
	for _, r := range fresh {
		if !r.Expired {
			required += int64(len(targets[r.Sender]) + len(targets[r.Recipient]))
		}
	}
	if a := s.tasks.current.Load(); required > 0 && required <= taskWindow && s.taskSpace.Load() >= required && (a == nil || a.left.Load() < required) {
		return errBudget
	}
	var values []string
	var bind []any
	outcomes := make(map[string][]int64)
	for _, r := range fresh {
		count := int64(len(targets[r.Sender]) + len(targets[r.Recipient]))
		reason := ""
		switch {
		case r.Expired:
			reason = "expired"
		case count == 0:
			reason = "no_device"
		case !s.tasks.take(count):
			if a := s.tasks.current.Load(); a == nil || time.Now().After(a.until) {
				return errBudget
			}
			reason = "task_capacity"
		default:
			for _, u := range []int64{r.Sender, r.Recipient} {
				for _, d := range targets[u] {
					values = append(values, "(?,?,?,UTC_TIMESTAMP(3))")
					bind = append(bind, r.ID, d.UserID, d.Hash)
				}
			}
		}
		outcomes[reason] = append(outcomes[reason], r.ID)
	}
	// Keep statements below MySQL's placeholder limit, including large fanout.
	for len(values) > 0 {
		n := min(len(values), 512)
		if _, err = tx.ExecContext(ctx, "INSERT INTO notify_tasks(msgid,userid,device,due) VALUES "+strings.Join(values[:n], ","), bind[:3*n]...); err != nil {
			return err
		}
		values = values[n:]
		bind = bind[3*n:]
	}
	for reason, list := range outcomes {
		q, args, _ = sqlx.In(`UPDATE notify_outbox FORCE INDEX(PRIMARY) SET plannedat=UTC_TIMESTAMP(3),reason=?,purgeat=IF(?='',NULL,UTC_TIMESTAMP(3)+INTERVAL 2 MINUTE) WHERE msgid IN (?)`, reason, reason, list)
		if _, err = tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err == nil {
		for k, list := range outcomes {
			if k != "" {
				s.count(k, len(list))
			}
		}
	}
	return err
}
