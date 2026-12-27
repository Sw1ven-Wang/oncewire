package main

import (
	"slices"
	"sync"
	"time"

	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/push"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

// Separate concurrency limits keep a burst of metadata requests from blocking
// pushes. When saturated, deliver immediately without the optional count.
type unreadSlots chan struct{}

var metaCounts = make(unreadSlots, 8)
var pushCounts = make(unreadSlots, 4)

// Source of the counts, replaced in tests.
var unreadStore = struct {
	enabled func() bool
	byTopic func(uid types.Uid, topic string) map[string]types.TopicCounts
}{store.VisibleUnread, store.UnreadByTopic}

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

// countedTopic is a topic which the client knows as 'name'.
type countedTopic struct {
	name, topic string
}

// countsRequest is a count of unread messages which follows a reply to {get}. It
// belongs to the topic's run loop, except that 'counts' is filled in elsewhere.
type countsRequest struct {
	sess     *Session
	uid      types.Uid
	original string
	topics   []countedTopic
	counts   map[string]types.TopicCounts
}

// countUnread starts counting and returns immediately. The result comes back to
// the run loop: only there it's known if the user may still receive it, and it
// cannot overtake an eviction or a change of permissions.
func (t *Topic) countUnread(req *countsRequest) {
	if len(req.topics) == 0 || req.sess.proto == GRPC {
		// The gRPC protocol has no field for the count.
		return
	}
	var only string
	if len(req.topics) == 1 {
		only = req.topics[0].topic
	}
	started := true
	metaCounts.run(func() {
		req.counts = unreadStore.byTopic(req.uid, only)
		select {
		case t.counted <- req:
		case <-t.done:
		}
	}, func() { started = false })
	if started {
		if t.counting == nil {
			t.counting = make(map[*countsRequest]struct{})
		}
		t.counting[req] = struct{}{}
	}
}

// accessChanged excludes a contact from the counts in progress: they could have
// been made with the permissions which are no longer there. 'me' topic only.
func (t *Topic) accessChanged(pres *MsgServerPres) {
	if pres.What != "gone" && (pres.What != "acs" || pres.AcsTarget != "") {
		return
	}
	for req := range t.counting {
		req.topics = slices.DeleteFunc(req.topics, func(c countedTopic) bool {
			return c.name == pres.Src || c.name == types.GrpToChn(pres.Src)
		})
	}
}

// replyCounts sends finished counts, unless the session or the permission is gone.
func (t *Topic) replyCounts(req *countsRequest) {
	delete(t.counting, req)

	sess := req.sess
	if sess.multi != nil {
		// Sessions of another node: it knows which of them are attached.
		sess = sess.multi
	}
	pssd, attached := t.sessions[sess]
	if !attached || !sess.isMultiplex() && pssd.uid != req.uid ||
		t.isInactive() || globals.cluster.isPartitioned() {
		return
	}

	now := types.TimeNow()
	meta := &MsgServerMeta{Topic: req.original, Timestamp: &now}
	pud, ok := t.perUser[req.uid]
	if t.cat == types.TopicCatMe {
		presencer := (pud.modeGiven & pud.modeWant).IsPresencer()
		for _, c := range req.topics {
			// Topics which cannot be read are not counted.
			if n, ok := req.counts[c.topic]; ok {
				meta.Sub = append(meta.Sub, MsgTopicSub{
					Instance:  n.Instance,
					Topic:     c.name,
					SeqId:     n.SeqId,
					ReadSeqId: n.ReadSeqId,
					Unread:    n.Unread,
					// Clients which do not know about counts take any contact without it for offline.
					Online: presencer && t.perSubs[c.name].online,
				})
			}
		}
	} else if ok && pud.canRead() {
		if n, ok := req.counts[req.topics[0].topic]; ok {
			meta.Desc = &MsgTopicDesc{Instance: n.Instance, SeqId: n.SeqId, ReadSeqId: n.ReadSeqId, Unread: n.Unread}
		}
	}
	if meta.isCounts() {
		req.sess.queueOut(&ServerComMessage{Meta: meta})
	}
}

// isCounts tells if it is a separate packet with nothing but the counts.
func (src *MsgServerMeta) isCounts() bool {
	return src != nil && (src.Desc != nil && src.Desc.Unread != nil || len(src.Sub) > 0 && src.Sub[0].Unread != nil)
}

// A push waits for this long for the earlier ones to the same users.
const badgeWait = time.Second

// badgeOrder has the last push with a pending count for each user.
var badgeOrder = struct {
	lock sync.Mutex
	last map[types.Uid]chan struct{}
}{last: make(map[types.Uid]chan struct{})}

// pushWithUnread adds the counts to a push and sends it. Counts for the same user
// are read and sent one after another, otherwise an older badge could replace
// a newer one. Must be called sequentially.
func (slots unreadSlots) pushWithUnread(rcpt *push.Receipt, ids []types.Uid,
	lookup func(...types.Uid) (map[types.Uid]int, error), send func(*push.Receipt)) {

	select {
	case slots <- struct{}{}:
	default:
		send(rcpt)
		return
	}

	done := make(chan struct{})
	var earlier []chan struct{}
	badgeOrder.lock.Lock()
	for _, uid := range ids {
		if last := badgeOrder.last[uid]; last != nil && !slices.Contains(earlier, last) {
			earlier = append(earlier, last)
		}
		badgeOrder.last[uid] = done
	}
	badgeOrder.lock.Unlock()

	go func() {
		defer func() {
			// Those who wait for this push must not overtake the earlier ones.
			for _, prev := range earlier {
				<-prev
			}
			badgeOrder.lock.Lock()
			for _, uid := range ids {
				if badgeOrder.last[uid] == done {
					delete(badgeOrder.last, uid)
				}
			}
			badgeOrder.lock.Unlock()
			close(done)
			<-slots
		}()

		if len(earlier) > 0 {
			timeout := time.NewTimer(badgeWait)
			defer timeout.Stop()
			for _, prev := range earlier {
				select {
				case <-prev:
				case <-timeout.C:
					// Better without a badge than late.
					send(rcpt)
					return
				}
			}
		}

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
	}()
}
