package main

import (
	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/store/types"
)

// Separate concurrency limits keep a burst of metadata requests from blocking
// pushes. When saturated, deliver immediately without the optional count.
type unreadSlots chan struct{}

var metaCounts = make(unreadSlots, 8)
var pushCounts = make(unreadSlots, 4)

func (slots unreadSlots) run(work, fallback func()) {
	select {
	case slots <- struct{}{}:
		go func() {
			defer func() { <-slots }()
			work()
		}()
	default:
		fallback()
	}
}

func (slots unreadSlots) pushWithUnread(rcpt *push.Receipt, ids []types.Uid,
	lookup func(...types.Uid) (map[types.Uid]int, error), send func(*push.Receipt)) {
	slots.run(func() {
		counts, err := lookup(ids...)
		if err != nil {
			logs.Warn.Println("push unread:", err)
		} else {
			for uid, r := range rcpt.To {
				if count, ok := counts[uid]; ok {
					r.Unread = new(count)
					rcpt.To[uid] = r
				}
			}
		}
		send(rcpt)
	}, func() { send(rcpt) })
}
