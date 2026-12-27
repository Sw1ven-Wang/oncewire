package main

import (
	"crypto/sha256"
	"fmt"
	"testing"
	"time"
)

func TestSharedReceivers(t *testing.T) {
	sender := &client{uid: "first"}
	reader := &client{index: 1}
	group := &room{name: "grpA", members: []*client{sender, reader}}
	sample := &sample{seq: 40, code: 202}
	sample.expect(group)
	sample.identify(sender, publication(group.name, 0, 200, false))
	data := delivery{Topic: group.name, From: sender.uid, Seq: 40}
	data.Head.CMID = sample.id
	digest := sample.digest
	sample.checkDelivery(reader, &data, digest, time.Millisecond)
	sample.checkDelivery(reader, &data, digest, time.Second)
	// The same sequence in another topic is independent.
	other := delivery{Topic: "grpB", Seq: 100}
	reader.checkOrder(&other)
	if sample.checkDelivery(sender, &data, sha256.Sum256([]byte("changed")), time.Millisecond) {
		t.Fatal("accepted changed body")
	}
	data.From = "wrong"
	if sample.checkDelivery(sender, &data, digest, time.Millisecond) {
		t.Fatal("accepted wrong sender")
	}
	data.From = sender.uid
	data.Head.CMID = "wrong"
	if sample.checkDelivery(sender, &data, digest, time.Millisecond) {
		t.Fatal("accepted wrong ID")
	}
	data.Head.CMID = sample.id
	data.Seq = 39
	sample.checkDelivery(reader, &data, digest, time.Millisecond)
	var ds deliveryStats
	ds.add(0, sample)
	if ds.repeated != 2 || ds.wanted-len(ds.got) != 1 || ds.outOfOrder != 1 || ds.wrongSeq != 1 || ds.unexpected != 3 {
		t.Fatalf("receiver audit: %+v", ds)
	}
}

func TestSharedRows(t *testing.T) {
	s := &sample{code: 202, topic: "room", seq: 41,
		identity: identity{id: "a", sender: &client{index: 6}, digest: sha256.Sum256([]byte("text"))}}
	line := fmt.Sprintf("room\t1\t41\tbnhot6\ta\t%x\t1", s.digest)
	state := &cohort{Rooms: []sharedRoom{{Name: "room", Instance: 1, Last: 40}}}
	good := []string{line}
	for _, tc := range []struct {
		rows  []string
		valid bool
	}{
		{good, true}, {nil, false}, {[]string{line, line}, false},
		{[]string{fmt.Sprintf("room\t2\t41\tbnhot6\ta\t%x\t1", s.digest)}, false},
		{[]string{fmt.Sprintf("room\t1\t41\tbnhot7\ta\t%x\t1", s.digest)}, false},
		{[]string{fmt.Sprintf("room\t1\t41\tbnhot6\ta\t%x\t0", s.digest)}, false},
	} {
		if ok := state.matchRows([]*sample{s}, tc.rows); ok != tc.valid {
			t.Fatal("row check", tc.valid, ok)
		}
	}
}

func TestOrdinaryRooms(t *testing.T) {
	all := make([]*client, 120)
	for i := range all {
		all[i] = &client{index: i}
	}
	for i := 0; i < 5; i++ {
		group := subscribers(all, i, 1, 100)
		if i == 0 {
			if len(group) != 100 || group[99].index != 99 {
				t.Fatal("hot")
			}
		} else if len(group) != 5 || group[0].index != 100+(i-1)*5 || group[4].index != 100+i*5-1 {
			t.Fatal("ordinary", i)
		}
	}
}

func TestSharedSeparateGroups(t *testing.T) {
	old := *separate
	*separate = true
	defer func() { *separate = old }()
	all := make([]*client, 100)
	for i := range all {
		all[i] = &client{index: i}
	}
	seen := make(map[int]bool)
	for i := range 20 {
		for _, member := range subscribers(all, i, 20, 5) {
			if member.index%20 != i || seen[member.index] {
				t.Fatal("overlap", member.index)
			}
			seen[member.index] = true
		}
	}
	if len(seen) != len(all) {
		t.Fatal("missing members")
	}
}
