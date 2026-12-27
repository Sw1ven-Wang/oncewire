package types

import (
	"errors"
	"time"
)

var ErrChatInstance = errors.New("chat instance changed")

type ChatDeletion struct {
	Instance string
	Final    bool
}

var ErrAttachmentMissing = errors.New("attachment missing")
var ErrMessageIDConflict = errors.New("message id conflict")

// MessageDedupKey identifies a publish request within its topic and sender.
// A zero key is used for legacy writes.
type MessageDedupKey struct {
	ID   string
	Hash [32]byte

	// RejectNew prevents a fresh insert while allowing a previous result to
	// be returned, e.g. when a retried call invitation is already active.
	RejectNew error
}

type MessageSaveResult struct {
	Duplicate  bool
	Deleted    bool
	Seq        int
	CreatedAt  time.Time
	MarkedRead bool
}

// MessageWrite is one numbered group publish. The adapter fills in Result
// and Err independently for every entry before control returns to the topic.
type MessageWrite struct {
	Message      *Message
	Key          MessageDedupKey
	ReadBySender bool
	Result       MessageSaveResult
	Err          error
}
