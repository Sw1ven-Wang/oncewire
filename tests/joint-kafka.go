// Read broker timestamps and committed offsets without joining the worker group.
// The only broker in the lab advertises an in-cluster address. Dial it via the
// loopback port-forward even after metadata discovery.
package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const topic = "oncewire-notifications-v1"
const group = "oncewire-devices-v1"

type record struct {
	ID        int64
	Instance  string
	Seq       int
	At        int64
	Partition int32
	Offset    int64
}

func check(ok bool) {
	if !ok {
		panic("invalid Kafka snapshot")
	}
}

func open(extra ...kgo.Opt) *kgo.Client {
	const addr = "127.0.0.1:6557"
	c, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(addr), kgo.Dialer(func(ctx context.Context, network, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, network, addr)
		}),
	}, extra...)...)
	check(err == nil)
	return c
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	c := open()
	defer c.Close()
	admin := kadm.NewClient(c)
	groups, err := admin.DescribeGroups(ctx, group)
	check(err == nil && groups[group].Err == nil)
	offsets, err := admin.FetchOffsetsForTopics(ctx, group, topic)
	check(err == nil)
	end, err := admin.ListEndOffsets(ctx, topic)
	check(err == nil && len(end[topic]) == 6)
	var start, last, committed [6]int64
	if len(os.Args) == 2 {
		check(json.Unmarshal([]byte(os.Args[1]), &start) == nil)
	}
	parts := map[int32]kgo.Offset{}
	for p, x := range end[topic] {
		off := offsets[topic][p]
		check(x.Err == nil && off.Err == nil && x.Offset >= start[p])
		last[p], committed[p] = x.Offset, max(0, off.At)
		if len(os.Args) == 2 && x.Offset > start[p] {
			parts[p] = kgo.NewOffset().At(start[p])
		}
	}
	records := []record{}
	if len(parts) > 0 {
		reader := open(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: parts}))
		defer reader.Close()
		next := start
		for next != last {
			batch := reader.PollFetches(ctx)
			check(batch.Err() == nil && ctx.Err() == nil)
			for _, r := range batch.Records() {
				p := r.Partition
				check(r.Offset == next[p] && r.Offset < last[p])
				var event record
				check(json.Unmarshal(r.Value, &event) == nil && event.Instance == string(r.Key) && event.ID > 0)
				event.Partition, event.Offset, event.At = p, r.Offset, r.Timestamp.UnixMilli()
				records = append(records, event)
				next[p]++
			}
		}
	}
	g := groups[group]
	check(json.NewEncoder(os.Stdout).Encode(map[string]any{
		"at": time.Now().UnixMilli(), "state": g.State, "members": len(g.Members),
		"end": last, "committed": committed, "records": records,
	}) == nil)
}
