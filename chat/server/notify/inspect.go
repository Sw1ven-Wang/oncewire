//go:build faultinject

package notify

import (
	"context"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"time"

	t "github.com/tinode/chat/server/store/types"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Inspect reads the isolated test topic without joining the real group.
// Emit only aggregate counts. This client never advances consumer offsets.
func Inspect() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := &service{brokers: []string{os.Getenv("ONCEWIRE_NOTIFY_BROKERS")}}
	admin, err := s.client(kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		return err
	}
	defer admin.Close()
	if os.Getenv("ONCEWIRE_NOTIFY_POISON") == "1" {
		for _, v := range []string{"?", `{"instance":"missing","id":2147483647,"seq":1}`} {
			if err = admin.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Key: []byte("missing"), Value: []byte(v)}).FirstErr(); err != nil {
				return err
			}
		}
		return nil
	}
	offsets, err := kadm.NewClient(admin).ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	parts := map[int32]kgo.Offset{}
	for p, x := range offsets[topic] {
		if x.Err != nil {
			return x.Err
		}
		if x.Offset > 0 {
			parts[p] = kgo.NewOffset().AtStart()
		}
	}
	if len(parts) == 0 {
		return errors.New("empty topic")
	}
	consumer, err := s.client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: parts}))
	if err != nil {
		return err
	}
	defer consumer.Close()
	count, duplicates, invalid := 0, 0, 0
	instance := os.Getenv("ONCEWIRE_NOTIFY_INSPECT")
	visited := map[int64]bool{}
	last := map[string]int{}
	for len(parts) > 0 {
		f := consumer.PollFetches(ctx)
		if err = f.Err(); err != nil {
			return err
		}
		for _, r := range f.Records() {
			if r.Offset+1 >= offsets[topic][r.Partition].Offset {
				delete(parts, r.Partition)
			}
			var e event
			if json.Unmarshal(r.Value, &e) != nil || e.Instance != string(r.Key) {
				invalid++
				continue
			}
			if instance != "" && e.Instance != instance {
				continue
			}
			if int32(crc32.ChecksumIEEE(r.Key)%t.NotificationShards) != r.Partition {
				return errors.New("partition mismatch")
			}
			if visited[e.ID] {
				duplicates++
				continue
			}
			if e.Seq <= last[e.Instance] {
				return errors.New("out of order")
			}
			visited[e.ID] = true
			last[e.Instance] = e.Seq
			count++
		}
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]int{"first": count, "duplicates": duplicates, "invalid": invalid})
}
