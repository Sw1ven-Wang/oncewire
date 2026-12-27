/******************************************************************************
 *  Description :
 *    Topic in a cluster which serves as a local representation of the master
 *    topic hosted at another node.
 *****************************************************************************/

package main

import (
	"net/http"
	"time"

	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/store/types"
)

// How long a topic without sessions waits for the master to answer a {sub}. One
// request to the database may take 10 seconds.
const proxyJoinTimeout = 30 * time.Second

func (t *Topic) runProxy(hub *Hub) {
	defer close(t.done)
	defer t.dropHistory()

	killTimer := time.NewTimer(t.proxyIdleTimeout())
	defer killTimer.Stop()
	if len(t.sessions) != 0 {
		killTimer.Stop()
	}
	// The hub has been asked to end this topic: the master's answer to another
	// {sub} would not be received.
	unloading := false

	leave := func(msg *ClientComMessage) {
		// msg.init changes below if the whole session is leaving.
		counted := msg.init
		if !t.handleProxyLeaveRequest(msg, killTimer) {
			sid := "nil"
			if msg.sess != nil {
				sid = msg.sess.sid
			}
			logs.Warn.Printf("proxy topic[%s]: failed to update proxy topic state for leave request - sid %s", t.name, sid)
			msg.sess.queueOut(ErrServiceUnavailableReply(msg, types.TimeNow()))
		}
		if counted && msg.sess.inflightReqs != nil {
			// If it's a client initiated request.
			msg.sess.inflightReqs.Done()
		}
	}

	for {
		select {
		case msg := <-t.reg:
			// See Topic.registerSession.
			for len(t.unreg) > 0 {
				leave(<-t.unreg)
			}
			// Request to add a connection to this topic
			if t.isInactive() || unloading {
				msg.sess.queueOut(ErrLockedReply(msg, types.TimeNow()))
			} else if err := globals.cluster.routeToTopicMaster(ProxyReqJoin, msg, t.name, msg.sess); err != nil {
				// Response (ctrl message) will be handled when it's received via the proxy channel.
				logs.Warn.Printf("proxy topic[%s]: route join request from proxy to master failed - %s", t.name, err)
				msg.sess.queueOut(ErrServiceUnavailableReply(msg, types.TimeNow()))
			} else {
				if t.joining == nil {
					t.joining = make(map[string]time.Time)
				}
				t.joining[msg.sess.sid+"/"+msg.Id] = time.Now().Add(proxyJoinTimeout)
			}
			// A refused first join has no future reply to start the idle timer.
			// Preserve the full wait for any other joins already forwarded.
			if wait := t.proxyIdleTimeout(); !unloading && len(t.sessions) == 0 {
				killTimer.Reset(wait)
			}
			if msg.sess.inflightReqs != nil {
				msg.sess.inflightReqs.Done()
			}

		case msg := <-t.unreg:
			leave(msg)

		case msg := <-t.clientMsg:
			// Content message intended for broadcasting to recipients
			if err := globals.cluster.routeToTopicMaster(ProxyReqBroadcast, msg, t.name, msg.sess); err != nil {
				logs.Warn.Printf("topic proxy[%s]: route broadcast request from proxy to master failed - %s", t.name, err)
				msg.reply(ErrServiceUnavailableReply(msg, types.TimeNow()))
			}

		case msg := <-t.serverMsg:
			if msg.Info != nil || msg.Pres != nil {
				globals.cluster.routeToTopicIntraCluster(t.name, msg, msg.sess)
			} else {
				// FIXME: should something be done here?
				logs.Err.Printf("ERROR!!! topic proxy[%s]: unexpected server-side message in proxy topic %s", t.name, msg.describe())
			}

		case msg := <-t.meta:
			// Request to get/set topic metadata
			if err := globals.cluster.routeToTopicMaster(ProxyReqMeta, msg, t.name, msg.sess); err != nil {
				logs.Warn.Printf("proxy topic[%s]: route meta request from proxy to master failed - %s", t.name, err)
				msg.sess.queueOut(ErrServiceUnavailableReply(msg, types.TimeNow()))
			}

		case upd := <-t.supd:
			// Either an update to 'me' user agent from one of the sessions or
			// background session comes to foreground.
			if len(t.sessions) == 0 {
				// The sender has been detached since.
				continue
			}
			req := ProxyReqMeUserAgent
			tmpSess := &Session{userAgent: upd.userAgent}
			if upd.sess != nil {
				// Subscribed user may not match session user. Find out who is subscribed
				pssd, ok := t.sessions[upd.sess]
				if !ok {
					logs.Warn.Printf("proxy topic[%s]: sess update request from detached session - sid %s", t.name, upd.sess.sid)
					continue
				}
				req = ProxyReqBgSession
				tmpSess.uid = pssd.uid
				tmpSess.sid = upd.sess.sid
				tmpSess.userAgent = upd.sess.userAgent
			}
			if err := globals.cluster.routeToTopicMaster(req, nil, t.name, tmpSess); err != nil {
				logs.Warn.Printf("proxy topic[%s]: route sess update request from proxy to master failed - %s", t.name, err)
			}

		case status := <-t.userStatus:
			t.handleUserStatus(status)

		case request := <-t.userDelete:
			if t.handleUserDelete(hub, request) {
				t.rejectRequests(request.reason)
				for s := range t.sessions {
					s.detachSession(t.name)
				}

				if err := globals.cluster.topicProxyGone(t.name); err != nil {
					logs.Warn.Printf("proxy topic[%s] shutdown: failed to notify master - %s", t.name, err)
				}

				if request.done != nil {
					request.done <- true
				}
				return
			}

		case msg := <-t.proxy:
			// The signal may be still pending. Never attach a session over a link
			// which is already known to be gone.
			t.syncMaster(killTimer)
			if t.fromMaster(msg) {
				t.proxyMasterResponse(msg, killTimer)
			}

		case <-t.masterReset:
			t.syncMaster(killTimer)

		case sd := <-t.exit:
			if sd.reason != StopShutdown {
				t.rejectRequests(sd.reason)
			}
			if sd.reason == StopRehashing || sd.reason == StopNone {
				t.invalidateProxySessions()
			}
			// Tell sessions to remove the topic
			for s := range t.sessions {
				s.detachSession(t.name)
			}

			if err := globals.cluster.topicProxyGone(t.name); err != nil {
				logs.Warn.Printf("proxy topic[%s] shutdown: failed to notify master - %s", t.name, err)
			}

			// Report completion back to sender, if 'done' is not nil.
			if sd.done != nil {
				sd.done <- true
			}
			return

		case <-killTimer.C:
			// Topic timeout
			unloading = true
			hub.unreg <- &topicUnreg{rcptTo: t.name}
		}
	}
}

// proxyIdleTimeout tells how long the topic stays without sessions. The answers to
// forwarded {sub} have nowhere to go if the topic is unloaded before they arrive.
func (t *Topic) proxyIdleTimeout() time.Duration {
	wait := idleProxyTopicTimeout
	now := time.Now()
	for request, until := range t.joining {
		if left := until.Sub(now); left <= 0 {
			delete(t.joining, request)
		} else if left > wait {
			wait = left
		}
	}
	return wait
}

// Takes a session leave request, forwards it to the topic master and
// modifies the local state accordingly.
// Returns whether the operation was successful.
func (t *Topic) handleProxyLeaveRequest(msg *ClientComMessage, killTimer *time.Timer) bool {
	// Detach session from topic; session may continue to function.
	var asUid types.Uid
	if msg.init {
		asUid = types.ParseUserId(msg.AsUser)
	}

	if asUid.IsZero() {
		if pssd, ok := t.sessions[msg.sess]; ok {
			asUid = pssd.uid
		} else {
			logs.Warn.Printf("proxy topic[%s]: leave request sent for unknown session", t.name)
			return false
		}
	}
	// Remove the session from the topic without waiting for a response from the master node
	// because by the time the response arrives this session may be already gone from the session store
	// and we won't be able to find and remove it by its sid.
	pssd, result := t.remSession(msg.sess, asUid)
	if _, attached := t.sessions[msg.sess]; !attached {
		// Even if it was not attached: otherwise the session is never able to join again.
		msg.sess.delSub(t.name)
	}
	if !msg.init {
		// Explicitly specify the uid because the master multiplex session needs to know which
		// of its multiple hosted sessions to delete.
		msg.AsUser = asUid.UserId()
		msg.Leave = &MsgClientLeave{}
		msg.init = true
	}
	// Make sure we set the Original field if it's empty (e.g. when session is terminating altogether).
	if msg.Original == "" {
		if t.cat == types.TopicCatGrp && t.isChan {
			// It's a channel topic. Original topic name depends the subscription type.
			if result && pssd.isChanSub {
				msg.Original = types.GrpToChn(t.xoriginal)
			} else {
				msg.Original = t.xoriginal
			}
		} else {
			msg.Original = t.original(asUid)
		}
	}

	err := globals.cluster.routeToTopicMaster(ProxyReqLeave, msg, t.name, msg.sess)
	if err != nil {
		logs.Warn.Printf("proxy topic[%s]: route leave request from proxy to master failed - %s", t.name, err)
	}
	if len(t.sessions) == 0 {
		// No more sessions attached. Start the countdown.
		killTimer.Reset(t.proxyIdleTimeout())
	}
	return err == nil
}

// Called exclusively by the proxy loop, including when rehash shutdown
// overtakes a queued invalidation.
func (t *Topic) invalidateProxySessions() {
	for sess, psd := range t.sessions {
		t.invalidateProxySession(sess, psd)
	}
}

func (t *Topic) invalidateProxySession(sess *Session, psd perSessionData) {
	// Clear both sides before notifying: otherwise subscribe()
	// answers "already subscribed" without contacting the master.
	delete(t.sessions, sess)
	sess.delSub(t.name)
	sess.presTermDirect([]string{topicNameForUser(t.name, psd.uid, psd.isChanSub)})
}

// syncMaster drops the attached sessions if the topic has a different master or
// the link to it was replaced. It compares states rather than counting events,
// so signals may be merged or arrive late.
func (t *Topic) syncMaster(killTimer *time.Timer) {
	c := globals.cluster
	if c == nil {
		return
	}
	node := c.ring.Load().Get(t.name)
	link := c.linkTo(node)
	if node == t.masterNode && link == t.masterLink {
		return
	}
	t.masterNode, t.masterLink = node, link
	t.dropHistory()
	t.invalidateProxySessions()
	killTimer.Reset(t.proxyIdleTimeout())
}

// fromMaster checks that the response belongs to the current subscriptions.
func (t *Topic) fromMaster(msg *ClusterResp) bool {
	return msg.Node == t.masterNode &&
		t.masterLink == clusterLink{generation: msg.ReqGeneration, peerGeneration: msg.Generation, fingerprint: msg.Fingerprint}
}

// masterDropped handles the end of a multiplexing session at the master.
func (t *Topic) masterDropped(chanSubs bool, killTimer *time.Timer) {
	for sess, psd := range t.sessions {
		if psd.isChanSub == chanSubs {
			t.invalidateProxySession(sess, psd)
		} else if psd.isChanSub {
			// While full subscribers are attached, channel readers are served
			// through the session which has just been dropped and could have
			// missed messages. Their own one still exists at the master.
			t.leaveMaster(sess, psd.uid, types.GrpToChn(t.name))
			t.invalidateProxySession(sess, psd)
		}
	}
	if len(t.sessions) == 0 {
		killTimer.Reset(t.proxyIdleTimeout())
	}
}

// leaveMaster ends a subscription at the master on behalf of the session.
func (t *Topic) leaveMaster(sess *Session, uid types.Uid, original string) {
	msg := &ClientComMessage{
		Leave:    &MsgClientLeave{},
		Original: original,
		RcptTo:   t.name,
		AsUser:   uid.UserId(),
		init:     true,
	}
	if err := globals.cluster.routeToTopicMaster(ProxyReqLeave, msg, t.name, sess); err != nil {
		logs.Warn.Printf("proxy topic[%s]: failed to release a subscription - %s", t.name, err)
	}
}

// addHistory collects parts of a history reply and passes it to the session as
// one item, same as a local topic does.
func (t *Topic) addHistory(msg *ClusterResp) {
	sess := globals.sessionStore.Get(msg.OrigSid)
	if sess == nil {
		// Its memory has been returned when the session ended.
		delete(t.history, msg.OrigSid)
		return
	}
	parts := t.history[msg.OrigSid]
	if parts == nil {
		parts = &historyParts{reply: historyMemory.open(sess)}
		if t.history == nil {
			t.history = make(map[string]*historyParts)
		}
		t.history[msg.OrigSid] = parts
	}
	for _, m := range msg.Batch {
		if parts.refused {
			break
		}
		if m.Data == nil {
			continue
		}
		m.history = parts.reply
		if err := historyMemory.add(parts.reply, historySize(m.Data.Head, m.Data.Content)); err != nil {
			logs.Warn.Printf("proxy topic[%s]: %s - sid %s", t.name, err, sess.sid)
			parts.refuse()
		}
	}
	if !parts.refused {
		parts.msgs = append(parts.msgs, msg.Batch...)
	}
	if msg.More {
		return
	}
	if !parts.refused && !sess.queueOutBatch(parts.msgs) {
		logs.Err.Printf("proxy topic[%s]: history does not fit the queue - sid %s", t.name, sess.sid)
		parts.refuse()
	}
	if !parts.refused {
		delete(t.history, msg.OrigSid)
	}
}

// confirmHistory replaces the confirmation of a reply which has not been passed on.
// It is the next {ctrl} for the session: the master sends both in a row.
func (t *Topic) confirmHistory(msg *ClusterResp) {
	parts := t.history[msg.OrigSid]
	if parts == nil || !parts.refused || msg.SrvMsg.Ctrl == nil || msg.SrvMsg.Ctrl.Code != http.StatusAlreadyReported {
		return
	}
	metrics.throttled[throttledHistory].Inc()
	delete(t.history, msg.OrigSid)
	ctrl := msg.SrvMsg.Ctrl
	msg.SrvMsg = ErrServiceUnavailableExplicitTs(ctrl.Id, ctrl.Topic, types.TimeNow(), ctrl.Timestamp)
}

// dropHistory forgets incomplete replies: the rest of them is not going to come.
func (t *Topic) dropHistory() {
	for _, parts := range t.history {
		historyMemory.drop(parts.reply)
	}
	t.history = nil
}

// proxyMasterResponse at proxy topic processes a master topic response to an earlier request.
func (t *Topic) proxyMasterResponse(msg *ClusterResp, killTimer *time.Timer) {
	if msg.Reset {
		t.masterDropped(msg.ResetChan, killTimer)
		return
	}
	if len(msg.Batch) > 0 {
		t.addHistory(msg)
		return
	}
	if msg.SrvMsg == nil {
		return
	}

	if msg.SrvMsg.Pres != nil && msg.SrvMsg.Pres.What == "acs" && msg.SrvMsg.Pres.Acs != nil {
		// If the server changed acs on this topic, update the internal state.
		t.updateAcsFromPresMsg(msg.SrvMsg.Pres)
	}

	if msg.OrigSid == "*" {
		// It is a broadcast.
		switch {
		case msg.SrvMsg.Pres != nil || msg.SrvMsg.Data != nil || msg.SrvMsg.Info != nil:
			// Regular broadcast.
			t.handleProxyBroadcast(msg.SrvMsg)
		case msg.SrvMsg.Ctrl != nil:
			// Ctrl broadcast. E.g. for user eviction.
			t.proxyCtrlBroadcast(msg.SrvMsg)
			if len(t.sessions) == 0 {
				killTimer.Reset(t.proxyIdleTimeout())
			}
		default:
		}
	} else {
		t.confirmHistory(msg)
		sess := globals.sessionStore.Get(msg.OrigSid)
		if sess == nil {
			logs.Warn.Printf("proxy topic[%s]: session %s not found; already terminated?", t.name, msg.OrigSid)
		}
		switch msg.OrigReqType {
		case ProxyReqJoin:
			ctrl := msg.SrvMsg.Ctrl
			if ctrl == nil {
				break
			}
			delete(t.joining, msg.OrigSid+"/"+ctrl.Id)
			// If the join also requested metadata, then more packets follow, such as 204 or
			// 208. They must not attach a session which has left in the meantime.
			attached := false
			if ctrl.Code == http.StatusOK && sess != nil {
				if t.cat == types.TopicCatP2P {
					if params, ok := ctrl.Params.(map[string]any); ok {
						if id, ok := params["instance"].(string); ok && id != t.instance {
							t.invalidateProxySessions()
							t.instance = id
						}
					}
				}
				sess.sessionStoreLock.Lock()
				// Make sure the session isn't gone yet.
				if session := globals.sessionStore.Get(msg.OrigSid); session != nil {
					// Successful subscriptions.
					t.addSession(session, msg.SrvMsg.uid, types.IsChannel(ctrl.Topic))
					session.addSub(t.name, &Subscription{
						instance:  t.instance,
						broadcast: t.clientMsg,
						done:      t.unreg,
						meta:      t.meta,
						supd:      t.supd,
					})
					attached = true
				}
				sess.sessionStoreLock.Unlock()
			}
			if ctrl.Code == http.StatusOK && !attached {
				// The session ended before it was attached here, so it could not leave.
				t.leaveMaster(&Session{sid: msg.OrigSid, uid: msg.SrvMsg.uid, background: msg.OrigBackground},
					msg.SrvMsg.uid, ctrl.Topic)
			}
			if len(t.sessions) > 0 {
				killTimer.Stop()
			} else {
				killTimer.Reset(t.proxyIdleTimeout())
			}
		case ProxyReqBroadcast, ProxyReqMeta, ProxyReqCall:
			// no processing
		case ProxyReqLeave:
			if msg.SrvMsg != nil && msg.SrvMsg.Ctrl != nil {
				// The session was removed when it asked to leave, and may be attached again.
				// All sessions are gone. Start the kill timer.
				if len(t.sessions) == 0 {
					killTimer.Reset(t.proxyIdleTimeout())
				}
				if msg.SrvMsg.Ctrl.Id == "" {
					// The client has not asked for it.
					return
				}
			}

		default:
			logs.Err.Printf("proxy topic[%s] received response referencing unexpected request type %d",
				t.name, msg.OrigReqType)
		}

		if msg.SrvMsg.Meta.isCounts() && sess != nil {
			// The master does not know when a session of this node leaves until
			// it is told, nor which protocol the session uses.
			if _, attached := t.sessions[sess]; !attached || sess.proto == GRPC {
				return
			}
		}

		if sess != nil && !sess.queueOut(msg.SrvMsg) {
			logs.Err.Printf("proxy topic[%s]: timeout in sending response - sid %s", t.name, sess.sid)
		}
	}
}

// handleProxyBroadcast broadcasts a Data, Info or Pres message to sessions attached to this proxy topic.
func (t *Topic) handleProxyBroadcast(msg *ServerComMessage) {
	if t.isInactive() {
		// Ignore broadcast - topic is paused or being deleted.
		return
	}

	if msg.Data != nil {
		t.lastID = msg.Data.SeqId
	}

	t.broadcastToSessions(msg)
}

// proxyCtrlBroadcast broadcasts a ctrl command to certain sessions attached to this proxy topic.
func (t *Topic) proxyCtrlBroadcast(msg *ServerComMessage) {
	if msg.Ctrl.Code == http.StatusResetContent && msg.Ctrl.Text == "evicted" {
		if params, ok := msg.Ctrl.Params.(map[string]any); ok && params["instance"] != nil && params["instance"] != t.instance {
			return
		}
		// We received a ctrl command for evicting a user.
		if msg.uid.IsZero() {
			logs.Err.Panicf("proxy topic[%s]: proxy received evict message with empty uid", t.name)
		}
		for sess := range t.sessions {
			// Proxy topic may only have ordinary sessions. No multiplexing or proxy sessions here.
			if _, removed := t.remSession(sess, msg.uid); removed {
				sess.delSub(t.name)
				if sess.sid != msg.SkipSid {
					sess.queueOut(msg)
				}
			}
		}
	}
}

// updateAcsFromPresMsg modifies user acs in Topic's perUser struct based on the data in `pres`.
func (t *Topic) updateAcsFromPresMsg(pres *MsgServerPres) {
	uid := types.ParseUserId(pres.Src)
	if uid.IsZero() {
		if t.cat != types.TopicCatMe {
			logs.Warn.Printf("proxy topic[%s]: received acs change for invalid user id '%s'", t.name, pres.Src)
		}
		return
	}

	// If t.perUser[uid] does not exist, pud is initialized with blanks, otherwise it gets existing values.
	pud := t.perUser[uid]
	dacs := pres.Acs
	if err := pud.modeWant.ApplyMutation(dacs.Want); err != nil {
		logs.Warn.Printf("proxy topic[%s]: could not process acs change - want: %s", t.name, err)
		return
	}
	if err := pud.modeGiven.ApplyMutation(dacs.Given); err != nil {
		logs.Warn.Printf("proxy topic[%s]: could not process acs change - given: %s", t.name, err)
		return
	}
	// Update existing or add new.
	t.perUser[uid] = pud
}
