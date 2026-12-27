package main

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/publishstats"
)

// PubOrigin follows a {pub} through the server, and its confirmation back to the
// node the client is connected to. Exported because it crosses the cluster.
type PubOrigin struct {
	// Random ID, empty if this message is not traced. Must not be derived from
	// the message or its sender.
	Trace string
	// When the message was received, by the clock of the client's node.
	At time.Time
	// Local timestamp only. The master starts a fresh clock after forwarding.
	queued time.Time
}

// Share of messages to trace, 0 to 1.
var traceShare float64

// Name of this node in traces.
var traceNode = "single"

func newPubOrigin() *PubOrigin {
	o := &PubOrigin{At: time.Now()}
	if traceShare > 0 && rand.Float64() < traceShare {
		o.Trace = fmt.Sprintf("%016x", rand.Uint64())
	}
	return o
}

// trace logs an event along with name-value pairs. The time comes first and has a
// fixed width, so that sorted lines of all nodes are in chronological order.
// Values must say nothing about the content, the sender or the topic.
func (o *PubOrigin) trace(event string, details ...any) {
	if o == nil || o.Trace == "" {
		return
	}
	var line strings.Builder
	fmt.Fprintf(&line, "trace id=%s ms=%010.3f node=%s event=%s", o.Trace,
		float64(max(0, int(time.Since(o.At).Microseconds())))/1000, traceNode, event)
	for i := 0; i+1 < len(details); i += 2 {
		fmt.Fprintf(&line, " %v=%v", details[i], details[i+1])
	}
	logs.Info.Println(line.String())
}

func (msg *ClientComMessage) startTopicWait() {
	if msg.Origin != nil && publishstats.Active.Load() != nil {
		msg.Origin.queued = time.Now()
	}
}

func (msg *ClientComMessage) replyQueueFull(ts time.Time) {
	msg.replyWithCause(ErrServiceUnavailableReply(msg, ts), publishstats.QueueFull)
}

// reply sends a response to the client.
func (msg *ClientComMessage) reply(resp *ServerComMessage) bool {
	return msg.replyWithCause(resp, publishstats.Other)
}

func (msg *ClientComMessage) replyWithCause(resp *ServerComMessage, cause publishstats.Cause) bool {
	resp.Origin = msg.Origin
	if resp.Ctrl != nil && resp.Ctrl.Code >= http.StatusBadRequest {
		if msg.Pub != nil && resp.Ctrl.Code == http.StatusServiceUnavailable {
			if m := publishstats.Active.Load(); m != nil {
				m.Unavailable[cause].Inc()
			}
		}
		msg.Origin.trace("rejected", "code", resp.Ctrl.Code)
	}
	return msg.sess.queueOut(resp)
}

// acked is called after a message was written to the client.
func (msg *ServerComMessage) acked() {
	if msg.Origin == nil || msg.Ctrl == nil {
		return
	}
	if msg.Ctrl.Code == http.StatusAccepted {
		metrics.ackSeconds.Observe(time.Since(msg.Origin.At).Seconds())
	}
	msg.Origin.trace("acked", "code", msg.Ctrl.Code)
}
