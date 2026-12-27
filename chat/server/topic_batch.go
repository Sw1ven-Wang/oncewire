package main

import (
	"encoding/json"
	"time"

	"github.com/tinode/chat/server/publishstats"
	"github.com/tinode/chat/server/store/types"
)

const groupBatchBytes = 64 << 10

type batchWriter struct {
	size int
	save func([]types.MessageWrite)
}

// A zero size is a hard boundary. Restrict headers to the business ID;
// even a plain string with a replacement or call header has side effects.
func batchBytes(t *Topic, msg *ClientComMessage) int {
	pub := msg.Pub
	if t.cat != types.TopicCatGrp || t.isChan || t.isProxy || pub == nil || msg.Extra != nil ||
		msg.Original != t.name || msg.RcptTo != t.name || pub.Topic != t.name ||
		msg.sess == nil || msg.sess.uid.IsZero() || msg.AsUser != msg.sess.uid.UserId() || len(pub.Head) != 1 {
		return 0
	}
	id, ok := pub.Head[clientMessageIDHeader].(string)
	if !ok || !clientMessageIDPattern.MatchString(id) {
		return 0
	}
	body, ok := pub.Content.(string)
	if !ok || len(body) > groupBatchBytes {
		return 0
	}
	encoded, err := json.Marshal(pub)
	if err != nil || len(encoded) > groupBatchBytes {
		return 0
	}
	return len(encoded)
}

// Only this topic's event loop consumes the queue. Snapshot the existing
// backlog before checking control channels; never pick up a later arrival.
// An account deletion is unbuffered, so hand it back to the outer loop.
func (t *Topic) handleQueuedClient(first *ClientComMessage, writer batchWriter) *userDeleteReq {
	n := min(writer.size-1, len(t.clientMsg))
	if n <= 0 || first.Pub == nil {
		t.handleClientMsg(first)
		return nil
	}
	used := batchBytes(t, first)
	if used == 0 {
		t.handleClientMsg(first)
		return nil
	}
	group := make([]*ClientComMessage, 1, n+1)
	group[0] = first
	var boundary *ClientComMessage
	var deletion *userDeleteReq
collect:
	for range n {
		if len(t.meta)+len(t.reg)+len(t.unreg)+len(t.serverMsg)+len(t.userStatus)+len(t.userGone)+len(t.exit)+len(t.supd) > 0 {
			break
		}
		select {
		case deletion = <-t.userDelete:
			break collect
		default:
		}
		select {
		case next := <-t.clientMsg:
			size := batchBytes(t, next)
			if size == 0 || used+size > groupBatchBytes {
				boundary = next
				break collect
			}
			group = append(group, next)
			used += size
		default:
			break collect
		}
	}
	if len(group) == 1 {
		t.handleClientMsg(first)
	} else {
		t.saveGroup(group, writer)
	}
	if boundary != nil {
		t.handleClientMsg(boundary)
	}
	return deletion
}

type groupEntry struct {
	uid     types.Uid
	refused *ServerComMessage
	cause   publishstats.Cause
	write   *types.MessageWrite
}

// No reply (including a refusal) or in-memory watermark is published until
// the write has completed. Keep the original order even across duplicates.
func (t *Topic) saveGroup(group []*ClientComMessage, writer batchWriter) {
	if m := publishstats.Active.Load(); m != nil {
		start := time.Now()
		for _, msg := range group {
			if msg.Origin != nil && !msg.Origin.queued.IsZero() {
				m.Queue.Observe(start.Sub(msg.Origin.queued).Seconds())
			}
		}
		defer func() { m.Service.Observe(time.Since(start).Seconds()) }()
	}
	entries := make([]groupEntry, len(group))
	writes := make([]types.MessageWrite, 0, len(group))
	for i, msg := range group {
		e := &entries[i]
		e.uid = types.ParseUserId(msg.AsUser)
		if e.refused, e.cause = t.admitPublish(msg, e.uid); e.refused != nil {
			continue
		}
		if e.refused, _ = t.checkWrite(msg, e.uid); e.refused != nil {
			continue
		}
		pub := msg.Pub
		hash, err := publishHash(pub.Head, pub.Content, nil)
		if err != nil {
			e.refused = ErrMalformedReply(msg, types.TimeNow())
			continue
		}
		outgoing, read := t.outgoingMessage(msg, e.uid, pub.Head, pub.Content)
		writes = append(writes, types.MessageWrite{Message: outgoing, ReadBySender: read,
			Key: types.MessageDedupKey{ID: pub.Head[clientMessageIDHeader].(string), Hash: hash}})
		e.write = &writes[len(writes)-1]
	}
	if n := len(writes); n > 0 {
		start := time.Now()
		globals.overload.beginBatch(start, n)
		writer.save(writes)
		now := time.Now()
		globals.overload.endBatch(start, now, n)
		metrics.saveSeconds.Observe(now.Sub(start).Seconds())
		metrics.saveBatchSize.Observe(float64(n))
	}
	// If a gap read fails, leave this batch behind the gap for the next
	// dispatch to recover. Keep replying to all confirmed writes.
	ok := true
	recoverThrough := func(seq int) bool {
		ok = ok && t.recoverBroadcasts(seq)
		return ok
	}
	for i, msg := range group {
		e := &entries[i]
		if e.refused != nil {
			msg.replyWithCause(e.refused, e.cause)
			continue
		}
		w := e.write
		countSaveResult(w.Result, w.Err)
		t.finishMessage(msg, e.uid, msg.Pub.NoEcho, w, false, nil, recoverThrough)
	}
}
