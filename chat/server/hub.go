/******************************************************************************
 *
 *  Description :
 *
 *    Main hub for processing events such as creating/tearing down topics,
 *    routing messages between topics.
 *
 *****************************************************************************/

package main

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tinode/chat/server/auth"
	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

// RequestLatencyDistribution is an array of request latency distribution bounds (in milliseconds).
// "var" because Go does not support array constants.
var requestLatencyDistribution = []float64{1, 2, 3, 4, 5, 6, 8, 10, 13, 16, 20, 25, 30, 40, 50, 65, 80, 100, 130,
	160, 200, 250, 300, 400, 500, 650, 800, 1000, 2000, 5000, 10000, 20000, 50000, 100000}

// OutgoingMessageSizeDistribution is an array of outgoing message size distribution bounds (in bytes).
var outgoingMessageSizeDistribution = []float64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 16384,
	65536, 262144, 1048576, 4194304, 16777216, 67108864, 268435456, 1073741824, 4294967296}

// Request to hub to remove the topic
type topicUnreg struct {
	expected *Topic
	// Original request, could be nil.
	pkt *ClientComMessage
	// Session making the request, could be nil.
	sess *Session
	// Routable name of the topic to drop. Duplicated here because pkt could be nil.
	rcptTo string
	// UID of the user being deleted. Duplicated here because pkt could be nil.
	forUser types.Uid
	// Unregister then delete the topic.
	del bool
	// Channel for reporting operation completion when deleting topics for a user.
	done chan<- bool
}

type userStatusReq struct {
	// UID of the user being affected.
	forUser types.Uid
	// New topic state value. Only types.StateSuspended is supported at this time.
	state types.ObjState
}

type userDeleteReq struct {
	// UID of the user being deleted.
	forUser types.Uid
	// Reason for stopping the topic.
	reason int
	// Channel for reporting completion of this topic's handling.
	done chan<- bool
}

// Hub is the core structure which holds topics.
type Hub struct {

	// Topics must be indexed by name
	topics *sync.Map

	// Current number of loaded topics
	numTopics atomic.Int64

	// Channel for routing client-side messages, buffered at 4096
	routeCli chan *ClientComMessage

	// Process get.info requests for topic not subscribed to, buffered 128.
	meta chan *ClientComMessage

	// Channel for routing server-generated messages, buffered at 4096
	routeSrv chan *ServerComMessage

	// subscribe session to topic, possibly creating a new topic, buffered at 256
	join chan *ClientComMessage

	// Remove topic from hub, possibly deleting it afterwards, buffered at 32
	unreg chan *topicUnreg

	// Channel for suspending/resuming users, buffered 128.
	userStatus chan *userStatusReq

	// Cluster request to rehash topics, unbuffered
	rehash chan bool

	// Request to unload all topics mastered at this node, buffered 1
	fence chan struct{}
	// Unregistered local topics which may be still running, *Topic -> nil
	stopping sync.Map
	// The 'sys' topic is being loaded by loadSys
	sysLoading atomic.Bool

	// Request to shutdown, unbuffered
	shutdown chan chan<- bool
}

func (h *Hub) topicGet(name string) *Topic {
	if t, ok := h.topics.Load(name); ok {
		return t.(*Topic)
	}
	return nil
}

func (h *Hub) topicPut(name string, t *Topic) {
	h.numTopics.Add(1)
	h.topics.Store(name, t)
}

func (h *Hub) topicDel(name string, expected *Topic) bool {
	if h.topics.CompareAndDelete(name, expected) {
		h.numTopics.Add(-1)
		return true
	}
	return false
}

func newHub() *Hub {
	h := &Hub{
		topics: &sync.Map{},
		// TODO: verify if these channels have to be buffered.
		routeCli:   make(chan *ClientComMessage, 4096),
		routeSrv:   make(chan *ServerComMessage, 4096),
		join:       make(chan *ClientComMessage, 256),
		unreg:      make(chan *topicUnreg, 256),
		rehash:     make(chan bool, 1),
		fence:      make(chan struct{}, 1),
		meta:       make(chan *ClientComMessage, 128),
		userStatus: make(chan *userStatusReq, 128),
		shutdown:   make(chan chan<- bool),
	}

	statsRegisterInt("LiveTopics")
	statsRegisterInt("TotalTopics")

	statsRegisterInt("IncomingMessagesWebsockTotal")
	statsRegisterInt("OutgoingMessagesWebsockTotal")

	statsRegisterInt("IncomingMessagesLongpollTotal")
	statsRegisterInt("OutgoingMessagesLongpollTotal")

	statsRegisterInt("IncomingMessagesGrpcTotal")
	statsRegisterInt("OutgoingMessagesGrpcTotal")

	statsRegisterInt("FileDownloadsTotal")
	statsRegisterInt("FileUploadsTotal")

	statsRegisterInt("CtrlCodesTotal2xx")
	statsRegisterInt("CtrlCodesTotal3xx")
	statsRegisterInt("CtrlCodesTotal4xx")
	statsRegisterInt("CtrlCodesTotal5xx")

	statsRegisterHistogram("RequestLatency", requestLatencyDistribution)
	statsRegisterHistogram("OutgoingMessageSize", outgoingMessageSizeDistribution)

	go h.run()

	// Initialize 'sys' topic. It will be initialized either as master or proxy.
	h.join <- &ClientComMessage{RcptTo: "sys", Original: "sys"}

	return h
}

func (h *Hub) run() {
	for {
		select {
		case join := <-h.join:
			// Handle a subscription request:
			// 1. Init topic
			// 1.1 If a new topic is requested, create it
			// 1.2 If a new subscription to an existing topic is requested:
			// 1.2.1 check if topic is already loaded
			// 1.2.2 if not, load it
			// 1.2.3 if it cannot be loaded (not found), fail
			// 2. Check access rights and reject, if appropriate
			// 3. Attach session to the topic
			// Is the topic already loaded?
			t := h.topicGet(join.RcptTo)
			if t == nil && join.Sub != nil && !globals.cluster.isRemoteTopic(join.RcptTo) && globals.cluster.isPartitioned() {
				// Another node may be the master of this topic now.
				if join.sess.inflightReqs != nil {
					join.sess.inflightReqs.Done()
				}
				join.sess.queueOut(ErrClusterUnreachableReply(join, join.Timestamp))
				continue
			}
			if t == nil {
				// Topic does not exist or not loaded.
				t = &Topic{
					name:      join.RcptTo,
					xoriginal: join.Original,
					// Indicates a proxy topic.
					isProxy:     globals.cluster.isRemoteTopic(join.RcptTo),
					sessions:    make(map[*Session]perSessionData),
					clientMsg:   make(chan *ClientComMessage, 192),
					serverMsg:   make(chan *ServerComMessage, 64),
					reg:         make(chan *ClientComMessage, 256),
					unreg:       make(chan *ClientComMessage, 256),
					meta:        make(chan *ClientComMessage, 64),
					userStatus:  make(chan *userStatusReq, 1),
					userDelete:  make(chan *userDeleteReq),
					userGone:    make(chan *ClusterUserGone, 8),
					perUser:     make(map[types.Uid]perUserData),
					exit:        make(chan *shutDown, 1),
					done:        make(chan struct{}),
					initialized: make(chan struct{}),
				}
				if globals.cluster != nil {
					if t.isProxy {
						t.proxy = make(chan *ClusterResp, 128)
						t.masterNode = globals.cluster.ring.Load().Get(t.name)
						t.masterLink = globals.cluster.linkTo(t.masterNode)
						t.masterReset = make(chan struct{}, 1)
					} else {
						// It's a master topic. Make a channel for handling
						// direct messages from the proxy.
						t.master = make(chan *ClusterSessUpdate, 8)
					}
				}
				// Topic is created in suspended state because it's not yet configured.
				t.markPaused(true)
				// Save topic now to prevent race condition.
				h.topicPut(join.RcptTo, t)

				// Configure the topic.
				go topicInit(t, join, h)
			} else {
				// Topic found.
				if join.sess == nil {
					// Repeated initialization of 'sys'.
					continue
				}
				if t.isInactive() {
					// Topic is either not ready or being deleted.
					if join.sess.inflightReqs != nil {
						join.sess.inflightReqs.Done()
					}
					join.sess.queueOut(ErrLockedReply(join, join.Timestamp))
					continue
				}
				// Topic will check access rights and send appropriate {ctrl}
				select {
				case t.reg <- join:
				default:
					if join.sess.inflightReqs != nil {
						join.sess.inflightReqs.Done()
					}
					join.sess.queueOut(ErrServiceUnavailableReply(join, join.Timestamp))
					logs.Err.Println("hub.join loop: topic's reg queue full", join.RcptTo, join.sess.sid,
						" - total queue len:", len(t.reg))
				}
			}

		case msg := <-h.routeCli:
			// This is a message from a session not subscribed to topic
			// Route incoming message to topic if topic permits such routing.
			if dst := h.topicGet(msg.RcptTo); dst != nil {
				// Everything is OK, sending packet to known topic
				if dst.clientMsg != nil {
					msg.startTopicWait()
					select {
					case dst.clientMsg <- msg:
					default:
						if msg.Pub != nil {
							msg.replyQueueFull(types.TimeNow())
						}
						logs.Err.Println("hub: topic's broadcast queue is full", dst.name)
					}
				} else {
					if msg.Pub != nil {
						msg.reply(ErrServiceUnavailableReply(msg, types.TimeNow()))
					}
					logs.Warn.Println("hub: invalid topic category for broadcast", dst.name)
				}
			} else if msg.Pub != nil {
				// A proxy may still consider the client subscribed after master
				// restart. Keep the publish pending until routing recovers.
				msg.reply(ErrServiceUnavailableReply(msg, types.TimeNow()))
			} else if msg.Note == nil {
				// Topic is unknown or offline.
				// Note is silently ignored, all other messages are reported as accepted to prevent
				// clients from guessing valid topic names.

				// TODO(gene): validate topic name, discarding invalid topics.

				logs.Info.Printf("Hub. Topic[%s] is unknown or offline", msg.RcptTo)

				msg.sess.queueOut(NoErrAcceptedExplicitTs(msg.Id, msg.RcptTo, types.TimeNow(), msg.Timestamp))
			}
		case msg := <-h.routeSrv:
			// This is a server message from a connection not subscribed to topic
			// Route incoming message to topic if topic permits such routing.
			if dst := h.topicGet(msg.RcptTo); dst != nil {
				// Everything is OK, sending packet to known topic
				select {
				case dst.serverMsg <- msg:
				default:
					logs.Err.Println("hub: topic's broadcast queue is full", dst.name)
				}
			} else if (strings.HasPrefix(msg.RcptTo, "usr") || strings.HasPrefix(msg.RcptTo, "grp")) &&
				globals.cluster.isRemoteTopic(msg.RcptTo) {
				// It is a remote topic.
				if err := globals.cluster.routeToTopicIntraCluster(msg.RcptTo, msg, msg.sess); err != nil {
					logs.Warn.Printf("hub: routing to '%s' failed", msg.RcptTo)
				}
			}
		case msg := <-h.meta:
			// Metadata read or update from a user who is not attached to the topic.
			if msg.Get != nil {
				if msg.MetaWhat == constMsgMetaDesc {
					go replyOfflineTopicGetDesc(msg.sess, msg)
				} else {
					go replyOfflineTopicGetSub(msg.sess, msg)
				}
			} else if msg.Set != nil {
				go replyOfflineTopicSetSub(msg.sess, msg)
			}

		case status := <-h.userStatus:
			// Suspend/activate user's topics.
			go h.topicsStateForUser(status.forUser, status.state == types.StateSuspended)

		case unreg := <-h.unreg:
			if unreg.expected != nil && h.topicGet(unreg.rcptTo) != unreg.expected {
				continue
			}
			reason := StopNone
			if unreg.del {
				reason = StopDeleted
			}
			if unreg.forUser.IsZero() {
				// The topic is being garbage collected or deleted.
				if err := h.topicUnreg(unreg.sess, unreg.rcptTo, unreg.pkt, reason); err != nil {
					logs.Err.Println("hub.topicUnreg failed:", err)
				}
			} else {
				// User is being deleted.
				go h.stopTopicsForUser(unreg.forUser, reason, unreg.done)
			}

		case <-h.rehash:
			// Cluster rehashing. Some previously local topics became remote,
			// and the other way round.
			// Such topics must be shut down at this node.
			h.topics.Range(func(_, t any) bool {
				topic := t.(*Topic)
				// Handle two cases:
				// 1. Master topic has moved out to another node.
				// 2. Proxy topic is running on a new master node
				//    (i.e. the master topic has moved to this node).
				if topic.isProxy != globals.cluster.isRemoteTopic(topic.name) {
					h.topicUnreg(nil, topic.name, nil, StopRehashing)
				}
				return true
			})

			// Check if 'sys' topic has migrated to this node.
			// The h.join may be full. We must call from another goroutine. Otherwise deadlock.
			go h.loadSys(globals.cluster)

		case <-h.fence:
			h.unloadMasters()

		case hubdone := <-h.shutdown:
			// Initialization may finish during shutdown and close done
			// without starting the topic loop or reading the exit request.
			var pending []*Topic
			h.topics.Range(func(_, v any) bool {
				t := v.(*Topic)
				select {
				case t.exit <- &shutDown{reason: StopShutdown}:
					pending = append(pending, t)
				case <-t.done:
				}
				return true
			})

			for _, t := range pending {
				<-t.done
			}

			logs.Info.Printf("Hub shutdown completed with %d topics", len(pending))

			// let the main goroutine know we are done with the cleanup
			hubdone <- true

			return

		case <-time.After(idleSessionTimeout):
		}
	}
}

// Pauses between attempts to load the 'sys' topic.
const (
	sysRetryMin = time.Second
	sysRetryMax = 30 * time.Second
)

// loadSys initializes the 'sys' topic if this node is its master and it's not loaded.
// Nobody subscribes to 'sys', so it retries until it succeeds.
func (h *Hub) loadSys(c *Cluster) {
	missing := func() bool {
		t := h.topicGet("sys")
		return (t == nil || !t.isLoaded()) && !c.isRemoteTopic("sys")
	}
	for missing() && h.sysLoading.CompareAndSwap(false, true) {
		for pause := sysRetryMin; missing(); pause = min(2*pause, sysRetryMax) {
			if h.topicGet("sys") == nil {
				h.join <- &ClientComMessage{RcptTo: "sys", Original: "sys"}
			}
			time.Sleep(pause)
		}
		// Check again: the topic could have been unloaded in the meantime.
		h.sysLoading.Store(false)
	}
}

// Saving a message takes this long if the database does not respond: the node
// can neither serve nor be replaced while a topic is stuck.
var unloadTimeout = 30 * time.Second

// unloadProbes is how many times in a row the database may be unavailable before
// the node is terminated nevertheless.
const unloadProbes = 10

// databaseResponds tells if terminating the node can help: it would not be able
// to start without the database.
var databaseResponds = func() bool {
	_, err := store.Topics.Get("sys")
	return err == nil
}

// stopNode lets the other nodes take over by terminating the process.
var stopNode = func(reason string) {
	logs.Err.Fatalln(reason)
}

// unloadMasters terminates all topics hosted by this node because their cached
// state may be outdated. The node resumes serving once all of them are done.
// Called by the hub's run loop.
func (h *Hub) unloadMasters() {
	c := globals.cluster
	if c == nil {
		return
	}
	// A request made after this line is still in the channel.
	want := c.lease.fenceWant.Load()
	h.topics.Range(func(_, v any) bool {
		if t := v.(*Topic); !t.isProxy {
			h.topicUnreg(nil, t.name, nil, StopFenced)
		}
		return true
	})
	// Includes topics unregistered earlier for any reason.
	var stopped []*Topic
	h.stopping.Range(func(t, _ any) bool {
		stopped = append(stopped, t.(*Topic))
		return true
	})
	limit, responds, stop := unloadTimeout, databaseResponds, stopNode
	timer := time.NewTimer(limit)
	go func() {
		defer timer.Stop()
		for _, t := range stopped {
			for running, probes := true, 1; running; probes++ {
				select {
				case <-t.done:
					running = false
				case <-timer.C:
					// Give up in the end: it may be the connections of this node only.
					online := responds() || probes >= unloadProbes
					select {
					case <-t.done:
						// The next topic gets its time too.
						timer.Reset(limit)
						continue
					default:
					}
					if online {
						stop("cluster: topic '" + t.name + "' does not stop, terminating the node")
						return
					}
					logs.Err.Printf("cluster: topic '%s' does not stop, no database: still refusing service", t.name)
					timer.Reset(limit)
				}
			}
			h.stopping.Delete(t)
		}
		c.lease.unloaded(want)
		logs.Info.Printf("cluster: unloaded %d local topics", len(stopped))
		h.loadSys(c)
	}()
}

// trackStopping remembers an unregistered topic until it stops running.
func (h *Hub) trackStopping(t *Topic) {
	if t.isProxy || globals.cluster == nil {
		return
	}
	h.stopping.Store(t, nil)
	go func() {
		<-t.done
		h.stopping.Delete(t)
	}()
}

// Update state of all topics associated with the given user:
// * all p2p topics with the given user
// * group topics where the given user is the owner.
// 'me' and fnd' are ignored here because they are direcly tied to the user object.
func (h *Hub) topicsStateForUser(uid types.Uid, suspended bool) {
	status := &userStatusReq{forUser: uid}
	if suspended {
		status.state = types.StateSuspended
	} else {
		status.state = types.StateOK
	}

	h.topics.Range(func(_ any, t any) bool {
		topic := t.(*Topic)
		select {
		case topic.userStatus <- status:
		case <-topic.done:
		}
		return true
	})
}

// topicUnreg deletes or unregisters the topic:
//
// Cases:
// 1. Topic being deleted
// 1.1 Topic is online
// 1.1.1 If the requester is the owner or if it's the last sub in a p2p topic (p2p may be sent internally when the last user unsubscribes):
// 1.1.1.1 Tell topic to stop accepting requests.
// 1.1.1.2 Hub deletes the topic from database
// 1.1.1.3 Hub unregisters the topic
// 1.1.1.4 Hub informs the origin of success or failure
// 1.1.1.5 Hub forwards request to topic
// 1.1.1.6 Topic evicts all sessions
// 1.1.1.7 Topic exits the run() loop
// 1.1.2 If the requester is not the owner
// 1.1.2.1 Send it to topic to be treated like {leave unsub=true}
//
// 1.2 Topic is offline
// 1.2.1 If requester is the owner
// 1.2.1.1 Hub deletes topic from database
// 1.2.2 If not the owner
// 1.2.2.1 Delete subscription from DB
// 1.2.3 Hub informs the origin of success or failure
// 1.2.4 Send notification to subscribers that the topic was deleted

// 2. Topic is just being unregistered (topic is going offline)
// 2.1 Unregister it with no further action
func (h *Hub) topicUnreg(sess *Session, topic string, msg *ClientComMessage, reason int) error {
	now := types.TimeNow()

	// TODO: when channel is deleted unsubscribe all devices from channel's FCM topic.

	if reason == StopDeleted {
		var asUid types.Uid
		if msg != nil {
			asUid = types.ParseUserId(msg.AsUser)
			if sess != nil && globals.cluster.isPartitioned() {
				sess.queueOut(ErrClusterUnreachableReply(msg, now))
				return errors.New("ownership of the topic is not confirmed")
			}
		}
		// Case 1 (unregister and delete)
		if t := h.topicGet(topic); t != nil {
			// Case 1.1: topic is online
			if t.isLoading() {
				// Neither the owner nor the members are known yet.
				if sess != nil {
					sess.queueOut(ErrServiceUnavailableReply(msg, now))
				}
				return nil
			}
			// Members belong to the topic's goroutine. A request of a P2P user is always
			// passed to the topic, which asks for deletion (msg == nil) after both users
			// have left: a repeated request must not count for the other user.
			// In a cluster only the master may delete a topic: it would go on serving its copy.
			if !t.isProxy && ((!asUid.IsZero() && t.owner == asUid) || (t.cat == types.TopicCatP2P && msg == nil && t.isInactive())) {
				// Case 1.1.1: requester is the owner or both users of a p2p topic are gone.
				t.markPaused(true)
				hard := true
				if msg != nil && msg.Del != nil {
					// Soft-deleting does not make sense for p2p topics.
					hard = msg.Del.Hard || t.cat == types.TopicCatP2P
				}
				if msg == nil {
					// Both users have left. They may have started over at another node: keep the new
					// topic. Unload this one even if deletion fails, the next load will finish it.
					if _, err := store.Topics.DeleteUnused(topic); err != nil {
						logs.Err.Println("hub: abandoned topic is not deleted", topic, err)
					}
				} else if err := store.Topics.Delete(topic, t.isChan, hard); err != nil {
					t.markPaused(false)
					if sess != nil {
						sess.queueOut(ErrUnknownReply(msg, now))
					}
					return err
				}
				if sess != nil {
					sess.queueOut(NoErrReply(msg, now))
				}

				if t.isChan {
					// Notify channel subscribers that the channel is deleted.
					sendPush(pushForChanDelete(t.name, now))
				}

				h.trackStopping(t)
				h.topicDel(topic, t)
				t.markDeleted()
				t.exit <- &shutDown{reason: StopDeleted}
				statsInc("LiveTopics", -1)
			} else if msg == nil {
				// The topic which has asked for it was unloaded, and the users have started over.
				return nil
			} else {
				// Case 1.1.2: requester is NOT the owner or not empty P2P.
				msg.MetaWhat = constMsgDelTopic
				msg.sess = sess
				select {
				case t.meta <- msg:
				default:
					// The topic may be waiting for the database, or for this hub.
					sess.queueOut(ErrServiceUnavailableReply(msg, now))
				}
			}
		} else {
			// Case 1.2: topic is offline.
			if msg == nil {
				// Both users of a P2P topic have left, but it was unloaded in the meantime.
				_, err := store.Topics.DeleteUnused(topic)
				return err
			}

			// Is user a channel subscriber? Use chnABC instead of grpABC and get only this user's subscription.
			var opts *types.QueryOpt
			if types.IsChannel(msg.Original) {
				topic = msg.Original
				opts = &types.QueryOpt{User: asUid}
			}

			// Get all subscribers of non-channel topics: we need to know how many are left and notify them.
			// Get only one subscription for channel users.
			subs, err := store.Topics.GetSubs(topic, opts)
			if err != nil {
				sess.queueOut(ErrUnknownReply(msg, now))
				return err
			}

			tcat := topicCat(topic)
			if len(subs) == 0 {
				if tcat == types.TopicCatP2P {
					// No subscribers: delete.
					store.Topics.DeleteUnused(topic)
				}
				sess.queueOut(InfoNoActionReply(msg, now))
				return nil
			}

			// Find subscription of the current user.
			var sub *types.Subscription
			user := asUid.String()
			for i := range subs {
				if subs[i].User == user {
					sub = &subs[i]
					break
				}
			}

			if sub == nil {
				// If user has no subscription, tell him all is fine
				sess.queueOut(InfoNoActionReply(msg, now))
				return nil
			}

			if !(sub.ModeGiven & sub.ModeWant).IsOwner() {
				// Case 1.2.2.1 Not the owner, but possibly last subscription in a P2P topic.

				var change types.ChatDeletion
				if tcat == types.TopicCatP2P {
					change, err = store.DeleteChatSubscription(topic, asUid, sub.Instance)
				} else {
					err = store.Subs.Delete(topic, asUid)
				}
				if err != nil {
					if err == types.ErrNotFound {
						sess.queueOut(InfoNoActionReply(msg, now))
						err = nil
					} else if err == types.ErrChatInstance {
						sess.queueOut(ErrServiceUnavailableReply(msg, now))
					} else {
						sess.queueOut(ErrUnknownReply(msg, now))
					}
					return err
				}

				if change.Final {
					pluginTopic(&Topic{name: topic}, plgActDel)
				} else if tcat == types.TopicCatP2P && change.Instance == "" && len(subs) < 2 {
					// The other user has left before: delete the entire topic, unless that user has just
					// started over. If it fails, the next load of the topic will finish it.
					if deleted, err := store.Topics.DeleteUnused(topic); err != nil {
						logs.Err.Println("hub: abandoned topic is not deleted", topic, err)
					} else if deleted {
						// Inform plugin that the topic was deleted.
						pluginTopic(&Topic{name: topic}, plgActDel)
					}
				}

				// Notify user's other sessions that the subscription is gone
				presSingleUserOfflineOffline(asUid, msg.Original, "gone", &presParams{instance: change.Instance}, sess.sid)
				if tcat == types.TopicCatP2P && len(subs) == 2 {
					uname1 := asUid.UserId()
					uid2 := types.ParseUserId(msg.Original)
					// Tell user1 to stop sending updates to user2 without passing change to user1's sessions.
					presSingleUserOfflineOffline(asUid, uid2.UserId(), "?none+rem", nilPresParams, "")
					// Don't change the online status of user1, just ask user2 to stop notification exchange.
					// Tell user2 that user1 is offline but let him keep sending updates in case user1 resubscribes.
					presSingleUserOfflineOffline(uid2, uname1, "off", nilPresParams, "")
				}

				// Inform plugin that the subscription was deleted.
				pluginSubscription(sub, plgActDel)

				if tcat == types.TopicCatP2P {
					// The master of the topic may have it loaded. Reply when it knows:
					// the user may start over right away.
					globals.cluster.userGone(topic, asUid, change, func(err error) {
						if err != nil {
							logs.Warn.Println("hub: chat deletion committed, retrying master notification", topic)
						}
						sess.queueOut(NoErrReply(msg, now))
					})
					return nil
				}
			} else {
				// Case 1.2.1.1: owner, delete the group topic from db. Only group topics have owners.
				// We don't know if the group topic is a channel, but cleaning it as a channel does no harm
				// other than a small performance penalty.
				if err := store.Topics.Delete(topic, true, msg.Del.Hard); err != nil {
					sess.queueOut(ErrUnknownReply(msg, now))
					return err
				}

				// The master of the topic may have it loaded.
				globals.cluster.topicGone(topic)

				// Notify subscribers that the group topic is gone.
				presSubsOfflineOffline(topic, tcat, subs, "gone", &presParams{}, sess.sid)

				// Notify channel subscribers that the channel is deleted.
				// The push will not be delivered to anybody if the topic is not a channel.
				sendPush(pushForChanDelete(topic, now))

				// Inform plugin that the topic was deleted.
				pluginTopic(&Topic{name: topic}, plgActDel)
			}

			sess.queueOut(NoErrReply(msg, now))
		}
	} else {
		// Case 2: just unregister.
		// If t is nil, it's not registered, no action is needed
		if t := h.topicGet(topic); t != nil {
			t.markDeleted()
			h.trackStopping(t)
			h.topicDel(topic, t)

			t.exit <- &shutDown{reason: reason}

			statsInc("LiveTopics", -1)
		}

		// sess && msg could be nil if the topic is being killed by timer or due to rehashing.
		if sess != nil && msg != nil {
			sess.queueOut(NoErrReply(msg, now))
		}
	}

	return nil
}

// Terminate all topics associated with the given user:
// * all p2p topics with the given user
// * group topics where the given user is the owner.
// * user's 'me', 'fnd', 'slf' topics.
func (h *Hub) stopTopicsForUser(uid types.Uid, reason int, alldone chan<- bool) {
	h.topics.Range(func(_ any, value any) bool {
		topic := value.(*Topic)
		if !topic.mayDeleteForUser(uid) {
			return true
		}
		var done chan bool
		if alldone != nil {
			done = make(chan bool, 1)
		}

		request := &userDeleteReq{
			forUser: uid,
			reason:  reason,
			done:    done,
		}
		select {
		case topic.userDelete <- request:
			if done != nil {
				<-done
			}
		case <-topic.done:
		}
		return true
	})

	if alldone != nil {
		alldone <- true
	}
}

// replyOfflineTopicGetDesc reads a minimal topic Desc from the database.
// The requester may or maynot be subscribed to the topic.
func replyOfflineTopicGetDesc(sess *Session, msg *ClientComMessage) {
	now := types.TimeNow()
	desc := &MsgTopicDesc{}
	asUid := types.ParseUserId(msg.AsUser)
	topic := msg.RcptTo

	if strings.HasPrefix(topic, "grp") || topic == "sys" {
		stopic, err := store.Topics.Get(topic)
		if err != nil {
			logs.Info.Println("replyOfflineTopicGetDesc", err)
			sess.queueOut(decodeStoreErrorExplicitTs(err, msg.Id, msg.Original, now, msg.Timestamp, nil))
			return
		}
		if stopic == nil {
			sess.queueOut(ErrTopicNotFoundReply(msg, now))
			return
		}

		desc.CreatedAt = &stopic.CreatedAt
		desc.UpdatedAt = &stopic.UpdatedAt
		desc.Public = stopic.Public
		desc.Trusted = stopic.Trusted
		desc.IsChan = stopic.UseBt
		desc.SubCnt = stopic.SubCnt
		if stopic.Owner == msg.AsUser {
			desc.DefaultAcs = &MsgDefaultAcsMode{
				Auth: stopic.Access.Auth.String(),
				Anon: stopic.Access.Anon.String(),
			}
		}
		// Report appropriate access level. Could be overridden below if subscription exists.
		desc.Acs = &MsgAccessMode{}
		switch sess.authLvl {
		case auth.LevelAuth, auth.LevelRoot:
			desc.Acs.Mode = stopic.Access.Auth.String()
		case auth.LevelAnon:
			desc.Acs.Mode = stopic.Access.Anon.String()
		}
	} else {
		// 'me' and p2p topics
		uid := types.ZeroUid
		if strings.HasPrefix(topic, "usr") {
			// User specified as usrXXX
			uid = types.ParseUserId(topic)
			topic = asUid.P2PName(uid)
		} else if strings.HasPrefix(topic, "p2p") {
			// User specified as p2pXXXYYY
			uid1, uid2, _ := types.ParseP2P(topic)
			if uid1 == asUid {
				uid = uid2
			} else if uid2 == asUid {
				uid = uid1
			}
		}

		if uid.IsZero() {
			logs.Warn.Println("replyOfflineTopicGetDesc: malformed p2p topic name")
			sess.queueOut(ErrMalformedReply(msg, now))
			return
		}

		suser, err := store.Users.Get(uid)
		if err != nil {
			sess.queueOut(decodeStoreErrorExplicitTs(err, msg.Id, msg.Original, now, msg.Timestamp, nil))
			return
		}
		if suser == nil {
			sess.queueOut(ErrUserNotFoundReply(msg, now))
			return
		}
		desc.CreatedAt = &suser.CreatedAt
		desc.UpdatedAt = &suser.UpdatedAt
		desc.Public = suser.Public
		desc.Trusted = suser.Trusted
		if sess.authLvl == auth.LevelRoot {
			desc.State = suser.State.String()
		}

		// Report appropriate access level. Could be overridden below if subscription exists.
		desc.Acs = &MsgAccessMode{}
		switch sess.authLvl {
		case auth.LevelAuth, auth.LevelRoot:
			desc.Acs.Mode = suser.Access.Auth.String()
		case auth.LevelAnon:
			desc.Acs.Mode = suser.Access.Anon.String()
		}
	}

	sub, err := store.Subs.Get(topic, asUid, strings.HasPrefix(topic, "grp"))
	if err != nil {
		logs.Warn.Println("replyOfflineTopicGetDesc:", err)
		sess.queueOut(decodeStoreErrorExplicitTs(err, msg.Id, msg.Original, now, msg.Timestamp, nil))
		return
	}

	if sub != nil && strings.HasPrefix(topic, "grp") && (!sub.ModeGiven.IsJoiner() || !sub.ModeGiven.IsReader()) {
		sess.queueOut(ErrPermissionDeniedReply(msg, now))
		return
	}
	if sub != nil && sub.DeletedAt == nil {
		desc.Private = sub.Private
		// FIXME: suspended topics should get no AW access.
		desc.Acs = &MsgAccessMode{
			Want:  sub.ModeWant.String(),
			Given: sub.ModeGiven.String(),
			Mode:  (sub.ModeGiven & sub.ModeWant).String(),
		}
	}

	sess.queueOut(&ServerComMessage{
		Meta: &MsgServerMeta{
			Id: msg.Id, Topic: msg.Original, Timestamp: &now, Desc: desc,
		},
	})
}

// replyOfflineTopicGetSub reads user's subscription from the database.
// Only own subscription is available.
// The requester must be subscribed but need not be attached.
func replyOfflineTopicGetSub(sess *Session, msg *ClientComMessage) {
	now := types.TimeNow()

	if msg.Get.Sub != nil && msg.Get.Sub.User != "" && msg.Get.Sub.User != msg.AsUser {
		sess.queueOut(ErrPermissionDeniedReply(msg, now))
		return
	}

	topicName := msg.RcptTo
	if types.IsChannel(msg.Original) {
		topicName = msg.Original
	}

	ssub, err := store.Subs.Get(topicName, types.ParseUserId(msg.AsUser), true)
	if err != nil {
		logs.Warn.Println("replyOfflineTopicGetSub:", err)
		sess.queueOut(decodeStoreErrorExplicitTs(err, msg.Id, msg.Original, now, msg.Timestamp, nil))
		return
	}

	if ssub == nil {
		sess.queueOut(ErrNotFoundExplicitTs(msg.Id, msg.Original, now, msg.Timestamp))
		return
	}

	if strings.HasPrefix(topicName, "grp") && (!ssub.ModeGiven.IsJoiner() || !ssub.ModeGiven.IsReader()) {
		sess.queueOut(ErrPermissionDeniedReply(msg, now))
		return
	}
	sub := MsgTopicSub{Acs: &MsgAccessMode{}}
	if ssub.DeletedAt == nil {
		sub.UpdatedAt = &ssub.UpdatedAt
		sub.Acs = &MsgAccessMode{
			Want:  ssub.ModeWant.String(),
			Given: ssub.ModeGiven.String(),
			Mode:  (ssub.ModeGiven & ssub.ModeWant).String(),
		}
		// Fnd is asymmetric: desc.private is a string, but sub.private is a []string.
		if types.GetTopicCat(msg.RcptTo) != types.TopicCatFnd {
			sub.Private = ssub.Private
		}
		sub.User = types.ParseUid(ssub.User).UserId()

		if (ssub.ModeGiven & ssub.ModeWant).IsReader() && (ssub.ModeWant & ssub.ModeGiven).IsJoiner() {
			sub.DelId = ssub.DelId
			sub.ReadSeqId = ssub.ReadSeqId
			sub.RecvSeqId = ssub.RecvSeqId
		}
	} else {
		sub.DeletedAt = ssub.DeletedAt
	}

	sess.queueOut(&ServerComMessage{
		Meta: &MsgServerMeta{
			Id: msg.Id, Topic: msg.Original, Timestamp: &now, Sub: []MsgTopicSub{sub},
		},
	})
}

// replyOfflineTopicSetSub updates Desc.Private and Sub.Mode when the topic is not loaded in memory.
// Only Private and Mode are updated and only for the requester. The requester must be subscribed to the
// topic but does not need to be attached.
func replyOfflineTopicSetSub(sess *Session, msg *ClientComMessage) {
	now := types.TimeNow()

	if (msg.Set.Desc == nil || msg.Set.Desc.Private == nil) && (msg.Set.Sub == nil || msg.Set.Sub.Mode == "") {
		sess.queueOut(InfoNotModifiedReply(msg, now))
		return
	}

	if msg.Set.Sub != nil && msg.Set.Sub.User != "" && msg.Set.Sub.User != msg.AsUser {
		sess.queueOut(ErrPermissionDeniedReply(msg, now))
		return
	}

	asUid := types.ParseUserId(msg.AsUser)

	topicName := msg.RcptTo
	if types.IsChannel(msg.Original) {
		topicName = msg.Original
	}

	sub, err := store.Subs.Get(topicName, asUid, false)
	if err != nil {
		logs.Warn.Println("replyOfflineTopicSetSub get sub:", err)
		sess.queueOut(decodeStoreErrorExplicitTs(err, msg.Id, msg.Original, now, msg.Timestamp, nil))
		return
	}

	if sub == nil {
		sess.queueOut(ErrNotFoundExplicitTs(msg.Id, msg.Original, now, msg.Timestamp))
		return
	}

	update := make(map[string]any)
	if msg.Set.Desc != nil && msg.Set.Desc.Private != nil {
		private, ok := msg.Set.Desc.Private.(map[string]any)
		if !ok {
			update = map[string]any{"Private": msg.Set.Desc.Private}
		} else if private, changed := mergeInterfaces(sub.Private, private); changed {
			update = map[string]any{"Private": private}
		}
	}

	if msg.Set.Sub != nil && msg.Set.Sub.Mode != "" {
		var modeWant types.AccessMode
		if err = modeWant.UnmarshalText([]byte(msg.Set.Sub.Mode)); err != nil {
			logs.Warn.Println("replyOfflineTopicSetSub mode:", err)
			sess.queueOut(decodeStoreErrorExplicitTs(err, msg.Id, msg.Original, now, msg.Timestamp, nil))
			return
		}

		if modeWant.IsOwner() != sub.ModeWant.IsOwner() {
			// No ownership changes here.
			sess.queueOut(ErrPermissionDeniedReply(msg, now))
			return
		}

		if types.GetTopicCat(msg.RcptTo) == types.TopicCatP2P {
			// For P2P topics ignore requests exceeding typesModeCP2P and do not allow
			// removal of 'A' permission.
			modeWant = modeWant&globals.typesModeCP2P | types.ModeApprove
		}

		if modeWant != sub.ModeWant {
			update["ModeWant"] = modeWant
			// Cache it for later use
			sub.ModeWant = modeWant
		}
	}

	if len(update) > 0 {
		err = store.Subs.Update(topicName, asUid, update)
		if err != nil {
			logs.Warn.Println("replyOfflineTopicSetSub update:", err)
			sess.queueOut(decodeStoreErrorExplicitTs(err, msg.Id, msg.Original, now, msg.Timestamp, nil))
		} else {
			var params any
			if update["ModeWant"] != nil {
				params = map[string]any{
					"acs": MsgAccessMode{
						Given: sub.ModeGiven.String(),
						Want:  sub.ModeWant.String(),
						Mode:  (sub.ModeGiven & sub.ModeWant).String(),
					},
				}
			}
			sess.queueOut(NoErrParamsReply(msg, now, params))
		}
	} else {
		sess.queueOut(InfoNotModifiedReply(msg, now))
	}
}
