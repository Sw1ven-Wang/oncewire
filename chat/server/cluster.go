package main

import (
	"encoding/gob"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net"
	"net/rpc"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tinode/chat/server/auth"
	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/push"
	rh "github.com/tinode/chat/server/ringhash"
	"github.com/tinode/chat/server/store/types"
)

const (
	// Network connection timeout.
	clusterNetworkTimeout = 350 * time.Millisecond
	// Pause before the second attempt to reconnect to a node. It doubles with
	// every further attempt up to the maximum, see reconnectDelay.
	clusterDefaultReconnectTime = 200 * time.Millisecond
	clusterMaxReconnectTime     = 1600 * time.Millisecond
	// A link which survived this long starts over with short pauses.
	clusterStableLink = 10 * time.Second
	// Number of replicas in ringhash.
	clusterHashReplicas = 20
	// Buffer size for sending requests from proxy to master. Has to absorb
	// clients rejoining all their topics at once.
	clusterProxyToMasterBuffer = 1024
	// Expand buffer size by this value for nodes over the basic 3-node setup.
	clusterProxyToMasterBufferPerNode = 256
	clusterRPCDeadline                = 400 * time.Millisecond
	clusterLease                      = 750 * time.Millisecond

	// Outbound queue of a multiplexing session. A history reply is one item.
	clusterMuxBuffer = 512
	// A history reply crosses the network in parts within these limits, so
	// that one RPC fits the deadline.
	clusterBatchCount = 100
	clusterBatchBytes = 128 << 10
	// Replies one session may send before other sessions get their turn.
	clusterWriteBurst = 16
	// Pause before offering a reply to a busy proxy topic again.
	clusterBusyRetry = 5 * time.Millisecond
	// Pause before queueing a session again when all writers are taken.
	clusterScheduleRetry = 20 * time.Millisecond
)

// Business errors which the peer returns. They say nothing about the link,
// except for errStaleGeneration, which only a new handshake can resolve.
var (
	errStaleGeneration = errors.New("cluster: stale peer generation")
	errStaleRequest    = errors.New("cluster: reply for a previous link")
	errProxyBusy       = errors.New("cluster: proxy topic busy")
)

func isPeerError(err, want error) bool {
	refused, ok := err.(rpc.ServerError)
	return ok && string(refused) == want.Error()
}

// ProxyReqType is the type of proxy requests.
type ProxyReqType int

// Individual request types.
const (
	ProxyReqNone      ProxyReqType = iota
	ProxyReqJoin                   // {sub}.
	ProxyReqLeave                  // {leave}
	ProxyReqMeta                   // {meta set|get}
	ProxyReqBroadcast              // {pub}, {note}
	ProxyReqBgSession
	ProxyReqMeUserAgent
	ProxyReqCall // Used in video call proxy sessions for routing call events.
)

type clusterNodeConfig struct {
	Name string `json:"name"`
	Addr string `json:"addr"`
}

type clusterConfig struct {
	// List of all members of the cluster, including this member
	Nodes []clusterNodeConfig `json:"nodes"`
	// Name of this cluster node
	ThisName string `json:"self"`
	// Deprecated: this field is no longer used.
	NumProxyEventGoRoutines int `json:"-"`
	// Failover configuration
	Failover *clusterFailoverConfig
}

// A recent transport round trip permits voting. Writes additionally need a
// majority that acknowledged the same ownership map.
type peerAck struct {
	at        time.Time
	signature string
	// The peer has been confirming this map without a gap since this moment.
	since time.Time
}

// ClusterNode is a client's connection to another node.
type ClusterNode struct {
	lock                       sync.Mutex
	owner                      *Cluster
	generation, peerGeneration uint64
	lastAck                    atomic.Pointer[peerAck]
	healthBusy                 atomic.Bool
	replies                    chan *Session
	routes                     chan peerRequest
	muxLock                    sync.Mutex

	// Connection-local protocol and identity are replaced with the endpoint.
	install  sync.Mutex
	incoming atomic.Pointer[clusterCodec]
	remote   clusterRelease
	wire     int
	refusal  string
	warned   time.Time
	endpoint *rpc.Client
	// True if the endpoint is believed to be connected
	connected bool
	// True if a go routine is trying to reconnect the node
	reconnecting bool
	// TCP address in the form host:port
	address string
	// Name of the node
	name string
	// Fingerprint of the node: unique value which changes when the node restarts.
	fingerprint int64

	// A number of times this node has failed in a row
	failCount int

	// Reconnection attempts since the link was last stable.
	retries     int
	connectedAt time.Time
	// Ends the pause between attempts early: the peer has just contacted us.
	redial chan struct{}

	// Closed once to stop all per-peer workers.
	done chan bool

	// IDs of multiplexing sessions belonging to this node.
	msess map[string]struct{}

	// Proxy to master requests, clusterProxyToMasterBuffer.
	p2mSender *forwardQueue
}

func (n *ClusterNode) p2mSenderLoop() {
	for {
		req := n.p2mSender.pop(n.done)
		if req == nil {
			// Stop
			return
		}

		if req.CliMsg != nil {
			req.CliMsg.Origin.trace("forwarded", "to", n.name)
		}
		if err := n.proxyToMaster(req); err == nil {
			if req.CliMsg != nil {
				metrics.forwards.Inc()
			}
		} else {
			logs.Warn.Println("p2mSenderLoop: call failed", n.name, err)
			// Enqueue succeeded, so the originating proxy is no longer
			// waiting for the forwarding result. Only report failed RPCs.
			if msg := req.CliMsg; msg != nil && msg.sess != nil && msg.Id != "" {
				switch req.ReqType {
				case ProxyReqJoin, ProxyReqMeta, ProxyReqBroadcast, ProxyReqLeave:
					msg.reply(ErrServiceUnavailableReply(msg, types.TimeNow()))
				}
			}
		}
	}
}

// ClusterSess is a basic info on a remote session where the message was created.
type ClusterSess struct {
	// IP address of the client. For long polling this is the IP of the last poll
	RemoteAddr string

	// User agent, a string provived by an authenticated client in {login} packet
	UserAgent string

	// ID of the current user or 0
	Uid types.Uid

	// User's authentication level
	AuthLvl auth.Level

	// Protocol version of the client: ((major & 0xff) << 8) | (minor & 0xff)
	Ver int

	// Human language of the client
	Lang string
	// Country of the client
	CountryCode string

	// Device ID
	DeviceID string

	// Device platform: "web", "ios", "android"
	Platform string

	// Session ID
	Sid string

	// Background session
	Background bool
}

// ClusterSessUpdate represents a request to update a session.
// User Agent change or background session comes to foreground.
type ClusterSessUpdate struct {
	// User this session represents.
	Uid types.Uid
	// Session id.
	Sid string
	// Session user agent.
	UserAgent string
}

// ClusterReq is either a Proxy to Master or Topic Proxy to Topic Master or intra-cluster routing request message.
type ClusterReq struct {
	Generation uint64
	// Name of the node sending this request
	Node string

	// Ring hash signature of the node sending this request
	// Signature must match the signature of the receiver, otherwise the
	// Cluster is desynchronized.
	Signature string

	// Fingerprint of the node sending this request.
	// Fingerprint changes when the node is restarted.
	Fingerprint int64

	// Type of request.
	ReqType ProxyReqType

	// Client message. Set for C2S requests.
	CliMsg *ClientComMessage
	// Message to be routed. Set for intra-cluster route requests.
	SrvMsg *ServerComMessage

	// Expanded (routable) topic name
	RcptTo string
	// Originating session
	Sess *ClusterSess
	// True when the topic proxy is gone.
	Gone bool
}

// ClusterRoute is intra-cluster routing request message.
type ClusterRoute struct {
	// Name of the node sending this request
	Node string

	// Ring hash signature of the node sending this request
	// Signature must match the signature of the receiver, otherwise the
	// Cluster is desynchronized.
	Signature string

	// Fingerprint of the node sending this request.
	// Fingerprint changes when the node is restarted.
	Fingerprint int64

	// Message to be routed. Set for intra-cluster route requests.
	SrvMsg *ServerComMessage

	// Originating session
	Sess *ClusterSess
}

// ClusterResp is a Master to Proxy response message.
type ClusterResp struct {
	Node        string
	Generation  uint64
	Fingerprint int64
	// Generation of the proxy's own link when it made the request.
	ReqGeneration uint64
	// Server message with the response.
	SrvMsg *ServerComMessage
	// Part of a history reply, instead of SrvMsg. More parts follow.
	Batch []*ServerComMessage
	More  bool
	// The master dropped the multiplexing session, instead of SrvMsg: the
	// sessions attached through it have to join again. ResetChan is true for
	// the session serving channel readers.
	Reset, ResetChan bool
	// Originating session ID to forward response to, if any.
	OrigSid string
	// The originating session was in the background.
	OrigBackground bool
	// Expanded (routable) topic name
	RcptTo string

	// Parameters sent back by the topic master in response a topic proxy request.

	// Original request type.
	OrigReqType ProxyReqType
}

// ClusterPing identifies both a process and a connection within its lifetime.
type ClusterPing struct {
	Signature  string
	Generation uint64
	// Name of the node sending this request.
	Node string

	// Fingerprint of the node sending this request.
	// Fingerprint changes when the node restarts.
	Fingerprint int64
}

// A connection is published only after the peer has invalidated the
// subscriptions belonging to the previous generation.
func (n *ClusterNode) reconnect() {
	n.lock.Lock()
	if n.connected || n.reconnecting {
		n.lock.Unlock()
		return
	}
	n.reconnecting = true
	attempt := n.retries
	n.lock.Unlock()
	for ; ; attempt++ {
		select {
		case <-n.done:
			return
		case <-n.redial:
		case <-time.After(reconnectDelay(attempt, n.critical())):
		}
		conn, err := net.DialTimeout("tcp", n.address, clusterNetworkTimeout)
		if err == nil {
			client := rpc.NewClient(conn)
			n.lock.Lock()
			n.generation++
			gen := n.generation
			n.lock.Unlock()
			remote, wire, ok := n.hello(client, gen)
			if !ok {
				client.Close()
				continue
			}
			ping := n.ping(gen)
			sent := time.Now()
			var match bool
			if err := boundedCall(client, "Cluster.Ping", n.pingFor(ping, wire), &match); err == nil {
				n.lock.Lock()
				select {
				case <-n.done:
					n.lock.Unlock()
					client.Close()
					return
				default:
				}
				n.endpoint = client
				n.remote, n.wire, n.refusal = remote, wire, ""
				n.connected = true
				n.reconnecting = false
				n.retries, n.connectedAt = attempt+1, time.Now()
				n.owner.recordAck(n, ping.Signature, sent, match)
				n.lock.Unlock()
				statsInc("LiveClusterNodes", 1)
				logs.Info.Println("cluster: connected to", n.name, gen, "wire", wire, remote)
				return
			}
			client.Close()
		}
	}
}

// reconnectDelay grows exponentially and is randomized, so that nodes do not
// dial each other in lockstep and a link which keeps failing calms down. If this
// node has no majority without the link, the lease has to be renewed in time.
func reconnectDelay(attempt int, critical bool) time.Duration {
	if attempt <= 0 {
		return rand.N(clusterDefaultReconnectTime / 2)
	}
	longest := clusterMaxReconnectTime
	if critical {
		longest = clusterLease / 2
	}
	pause := min(clusterDefaultReconnectTime<<min(attempt-1, 8), longest)
	return pause/2 + rand.N(pause/2)
}

// critical tells if this node together with the other connected peers is not a majority.
func (n *ClusterNode) critical() bool {
	c := n.owner
	if c == nil {
		return false
	}
	live := 1
	for _, peer := range c.nodes {
		if peer == n {
			continue
		}
		peer.lock.Lock()
		if peer.connected {
			live++
		}
		peer.lock.Unlock()
	}
	return live <= (len(c.nodes)+1)/2
}

// hurry ends the current pauses of the other peers which are being reconnected:
// they were chosen while there still was a majority without them.
func (n *ClusterNode) hurry() {
	if !n.critical() {
		return
	}
	for _, peer := range n.owner.nodes {
		if peer == n {
			continue
		}
		peer.lock.Lock()
		waiting := peer.reconnecting
		peer.lock.Unlock()
		if waiting {
			select {
			case peer.redial <- struct{}{}:
			default:
			}
		}
	}
}

func (n *ClusterNode) ping(gen uint64) *ClusterPing {
	return &ClusterPing{Node: n.owner.thisNodeName, Fingerprint: n.owner.fingerprint, Generation: gen, Signature: n.owner.ring.Load().Signature()}
}

// Close the transport, including a blocked request write. Waiting on a
// timer around Client.Go alone would leave its synchronous write unbounded.
func boundedCall(client *rpc.Client, proc string, req, resp any) error {
	timer := time.AfterFunc(clusterRPCDeadline, func() { client.Close() })
	err := client.Call(proc, req, resp)
	if !timer.Stop() {
		return errors.New("cluster: RPC deadline exceeded")
	}
	return err
}

func (n *ClusterNode) disconnect(endpoint *rpc.Client) {
	n.lock.Lock()
	if endpoint == nil || !n.connected || n.endpoint != endpoint {
		n.lock.Unlock()
		return
	}
	n.connected = false
	n.endpoint = nil
	n.wire = 0
	n.remote = clusterRelease{}
	// Reject replies still arriving for requests made over this connection.
	n.generation++
	if time.Since(n.connectedAt) > clusterStableLink {
		n.retries = 0
	}
	reconnect := !n.reconnecting && n.owner != nil
	n.lock.Unlock()
	if recoveryTrace {
		logs.Info.Println("recovery: lost", n.name)
	}
	statsInc("LiveClusterNodes", -1)
	endpoint.Close()
	if reconnect {
		select {
		case <-n.done:
			return
		default:
		}
		go func() {
			n.hurry()
			// Requests in flight, including leaves, are lost in either
			// direction. The peer does the same when it sees our next
			// generation, so neither side has to reset the other's link.
			n.owner.gcProxySessionsForNode(n.name)
			n.owner.resetProxies()
			n.reconnect()
		}()
	}
}

func (n *ClusterNode) failLink() {
	n.lock.Lock()
	ep := n.endpoint
	n.lock.Unlock()
	if ep != nil {
		n.disconnect(ep)
	}
}

func (n *ClusterNode) call(proc string, req, resp any) error {
	n.lock.Lock()
	endpoint, connected, gen, wire := n.endpoint, n.connected, n.generation, n.wire
	n.lock.Unlock()
	if !connected || endpoint == nil {
		return errors.New("cluster: node '" + n.name + "' not connected")
	}
	if reply, ok := req.(*ClusterResp); ok && reply.Generation != gen {
		return errors.New("cluster: stale reply")
	}
	if fwd, ok := req.(*ClusterReq); ok {
		if fwd.ReqType == ProxyReqLeave && fwd.Generation != 0 && fwd.Generation != gen {
			// The subscription ended together with its link. The user may
			// have joined again over the new one.
			return errors.New("cluster: stale leave")
		}
		fwd.Generation = gen
	}
	var ping *ClusterPing
	if proc == "Cluster.Ping" {
		ping = n.ping(gen)
		req = n.pingFor(ping, wire)
	}
	sent := time.Now()
	err := boundedCall(endpoint, proc, req, resp)
	if err != nil {
		// A peer which refuses a request is alive and reachable.
		if _, refused := err.(rpc.ServerError); !refused || isPeerError(err, errStaleGeneration) {
			n.disconnect(endpoint)
		}
	} else if proc == "Cluster.Ping" {
		n.lock.Lock()
		if n.endpoint == endpoint {
			n.owner.recordAck(n, ping.Signature, sent, *resp.(*bool))
		}
		n.lock.Unlock()
	}
	return err
}

// Every peer pair probes independently of the current leader and ring.
// A paused process cannot keep admitting writes with a stale active list.
func (n *ClusterNode) probe() {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-ticker.C:
			n.call("Cluster.Ping", nil, new(bool))
		}
	}
}

type peerRequest struct {
	method  string
	payload any
}

func (n *ClusterNode) enqueue(method string, payload any) error {
	select {
	case n.routes <- peerRequest{method, payload}:
		return nil
	default:
		return errors.New("cluster: peer queue full")
	}
}

func (n *ClusterNode) sendRoutes() {
	for {
		select {
		case <-n.done:
			return
		case req := <-n.routes:
			var rejected bool
			if err := n.call(req.method, req.payload, &rejected); err != nil || rejected {
				logs.Warn.Println("cluster: peer request failed", n.name, req.method, err)
			}
		}
	}
}

func (n *ClusterNode) sendReplies() {
	for {
		select {
		case <-n.done:
			return
		case s := <-n.replies:
			s.clusterWriteLoop(s.proxiedTopic)
		}
	}
}

// Elections run one independent call per peer and collect their results.
func (n *ClusterNode) callAsync(proc string, req, resp any, done chan *rpc.Call) {
	go func() {
		err := n.call(proc, req, resp)
		done <- &rpc.Call{ServiceMethod: proc, Args: req, Reply: resp, Error: err, Done: done}
	}()
}

// proxyToMaster forwards request from topic proxy to topic master.
func (n *ClusterNode) proxyToMaster(msg *ClusterReq) error {
	var rejected bool
	err := n.call("Cluster.TopicMaster", msg, &rejected)
	if err == nil && rejected {
		err = errors.New("cluster: topic master rejected forwarding")
	}
	return err
}

// proxyToMaster forwards request from topic proxy to topic master.
func (n *ClusterNode) proxyToMasterAsync(msg *ClusterReq) error {
	n.lock.Lock()
	msg.Generation = n.generation
	n.lock.Unlock()
	if !n.p2mSender.push(msg) {
		return errors.New("cluster: load exceeded")
	}
	return nil
}

// route routes server message within the cluster.
func (n *ClusterNode) route(msg *ClusterRoute) error {
	return n.enqueue("Cluster.Route", msg)
}

// Cluster is the representation of the cluster.
type Cluster struct {
	release    clusterRelease
	bootSchema int
	// Cluster nodes with RPC endpoints (excluding current node).
	nodes map[string]*ClusterNode
	// Name of the local node
	thisNodeName string
	// Fingerprint of the local node
	fingerprint int64

	// Resolved address to listed on
	listenOn string

	// Socket for inbound connections
	inbound *net.TCPListener
	// The object stays installed for outstanding requests. A nil cluster
	// means standalone mode, where no ownership checks are needed.
	stopped atomic.Bool
	// Ring hash for mapping topic names to nodes
	ring atomic.Pointer[rh.Ring]

	// Failover parameters. Could be nil if failover is not enabled
	fo *clusterFailover
	// Right to act as a master. Used only with failover.
	lease clusterLeaseState
}

// TopicMaster is a gRPC endpoint which receives requests sent by proxy topic to master topic.
func (c *Cluster) TopicMaster(msg *ClusterReq, rejected *bool) error {
	if l := globals.lifecycle; l != nil && l.drain {
		if !l.master.enter() {
			*rejected = true
			return nil
		}
		defer l.master.leave()
	}
	if globals.shuttingDown.Load() || c.stopped.Load() {
		*rejected = true
		return nil
	}
	*rejected = false

	node := c.nodes[msg.Node]
	if node == nil {
		*rejected = true
		logs.Warn.Println("cluster TopicMaster: request from an unknown node", msg.Node)
		return nil
	}

	// Master maintains one multiplexing session per proxy topic per node.
	// Except channel topics:
	// * one multiplexing session for channel subscriptions.
	// * one multiplexing session for group subscriptions.
	var msid string
	if msg.CliMsg != nil && types.IsChannel(msg.CliMsg.Original) {
		// If it's a channel request, use channel name.
		msid = msg.CliMsg.Original
	} else {
		msid = msg.RcptTo
	}
	// Append node name.
	node.muxLock.Lock()
	defer node.muxLock.Unlock()
	node.lock.Lock()
	generation, connected := node.generation, node.connected && node.peerGeneration == msg.Generation && node.fingerprint == msg.Fingerprint
	node.lock.Unlock()
	if !connected {
		// Sessions of the previous link are released along with it.
		*rejected = true
		return nil
	}
	suffix := "-" + msg.Node + "-" + strconv.FormatUint(generation, 10) + "-" + strconv.FormatUint(msg.Generation, 10)
	msid += suffix
	msess := globals.sessionStore.Get(msid)

	if msg.Gone {
		// Proxy topic is gone. Tear down the local auxiliary session.
		// If it was the last session, master topic will shut down as well.
		msess.invalidateMux()

		if t := globals.hub.topicGet(msg.RcptTo); t != nil && t.isChan {
			// If it's a channel topic, also stop the "chnX-" local auxiliary session.
			globals.sessionStore.Get(types.GrpToChn(t.name) + suffix).invalidateMux()
		}

		return nil
	}

	leave := msg.ReqType == ProxyReqLeave
	update := msg.ReqType == ProxyReqMeUserAgent || msg.ReqType == ProxyReqBgSession
	if msess != nil && msess.closing.Load() || msess == nil && (leave || update) {
		// The proxy is about to learn that its subscriptions are gone. Only new
		// requests of clients may start another multiplexing session.
		*rejected = true
		return nil
	}

	if c.isPartitioned() || msg.Signature != c.ring.Load().Signature() {
		// Detaching changes nothing but the state of this node, and is not
		// going to be repeated. Everything else has to wait.
		if !leave || msg.CliMsg == nil || msg.CliMsg.Leave == nil || msg.CliMsg.Leave.Unsub {
			logs.Warn.Println("cluster TopicMaster: not the owner at the moment", msg.RcptTo)
			*rejected = true
			if leave {
				// The proxy has already detached the user.
				msess.invalidateMux()
			}
			return nil
		}
	}

	if msess != nil && !leave && len(msess.send) > cap(msess.send)*3/4 {
		// Refuse new work rather than overflow and disconnect everybody.
		*rejected = true
		return nil
	}

	// Create a new multiplexing session if needed.
	if msess == nil {
		// If the session is not found, create it.
		var count int
		msess, count = globals.sessionStore.NewSession(node, msid)
		node.lock.Lock()
		node.msess[msid] = struct{}{}
		node.lock.Unlock()

		logs.Info.Println("cluster: multiplexing session started", msid, count)
		msess.proxiedTopic = msg.RcptTo
		msess.peerGeneration, msess.reqGeneration = generation, msg.Generation
	}

	// This is a local copy of a remote session.
	var sess *Session
	// Sess is nil for user agent changes and deferred presence notification requests.
	if msg.Sess != nil {
		// We only need some session info. No need to copy everything.
		sess = &Session{
			proto: PROXY,
			// Multiplexing session which actually handles the communication.
			multi: msess,
			// Local parameters specific to this session.
			sid:         msg.Sess.Sid,
			userAgent:   msg.Sess.UserAgent,
			remoteAddr:  msg.Sess.RemoteAddr,
			lang:        msg.Sess.Lang,
			countryCode: msg.Sess.CountryCode,
			proxyReq:    msg.ReqType,
			background:  msg.Sess.Background,
			uid:         msg.Sess.Uid,
		}
	}

	if msg.CliMsg != nil {
		msg.CliMsg.sess = sess
		msg.CliMsg.init = true
		if d := msess.drain; d != nil && sess != nil && msg.CliMsg.Id != "" {
			key := drainKey{sess.sid, msg.CliMsg.Id}
			d.track(key.sid, msg.CliMsg)
			defer func() {
				if *rejected {
					d.complete(key, true)
				}
			}()
		}
	}

	switch msg.ReqType {
	case ProxyReqJoin:
		select {
		case globals.hub.join <- msg.CliMsg:
		default:
			*rejected = true
		}

	case ProxyReqLeave:
		if t := globals.hub.topicGet(msg.RcptTo); t != nil {
			select {
			case t.unreg <- msg.CliMsg:
			default:
				// Must not be forgotten: release all sessions of this proxy.
				*rejected = true
				msess.invalidateMux()
			}
		} else {
			*rejected = true
			logs.Warn.Println("cluster: leave request for unknown topic", msg.RcptTo)
		}

	case ProxyReqMeta:
		if t := globals.hub.topicGet(msg.RcptTo); t != nil {
			select {
			case t.meta <- msg.CliMsg:
			default:
				*rejected = true
			}
		} else {
			*rejected = true
			logs.Warn.Println("cluster: meta request for unknown topic", msg.RcptTo)
		}

	case ProxyReqBroadcast:
		select {
		case globals.hub.routeCli <- msg.CliMsg:
		default:
			*rejected = true
		}

	case ProxyReqBgSession, ProxyReqMeUserAgent:
		if t := globals.hub.topicGet(msg.RcptTo); t != nil {
			// The queue is created while the topic is being loaded. Until then the
			// topic is inactive, so check it first.
			if t.isInactive() || t.supd == nil || sess == nil {
				logs.Warn.Println("cluster: dropped session update, topic is not ready", t.name, msg.ReqType)
				*rejected = true
				return nil
			}
			su := &sessionUpdate{}
			if msg.ReqType == ProxyReqBgSession {
				su.sess = sess
			} else {
				su.userAgent = sess.userAgent
			}
			select {
			case t.supd <- su:
			default:
				*rejected = true
			}
		} else {
			logs.Warn.Println("cluster: session update for unknown topic", msg.RcptTo, msg.ReqType)
		}

	default:
		logs.Warn.Println("cluster: unknown request type", msg.ReqType, msg.RcptTo)
		*rejected = true
	}

	return nil
}

// TopicProxy is a gRPC endpoint at topic proxy which receives topic master responses.
func (c *Cluster) TopicProxy(msg *ClusterResp, unused *bool) error {
	n := c.nodes[msg.Node]
	if n == nil {
		return errors.New("cluster: unknown reply peer")
	}
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.peerGeneration != msg.Generation || n.fingerprint != msg.Fingerprint {
		return errStaleGeneration
	}
	if n.generation != msg.ReqGeneration {
		// Our own link was replaced and the subscriptions were reset.
		return errStaleRequest
	}
	// This cluster member received a response from the topic master to be forwarded to the topic.
	// Find appropriate topic, send the message to it.
	if t := globals.hub.topicGet(msg.RcptTo); t != nil {
		if msg.SrvMsg != nil {
			msg.SrvMsg.uid = types.ParseUserId(msg.SrvMsg.AsUser)
		}
		select {
		case t.proxy <- msg:
		default:
			// The master keeps the reply and offers it again.
			return errProxyBusy
		}
	} else if !msg.Reset {
		logs.Warn.Println("cluster: master response for unknown topic", msg.RcptTo)
	}

	return nil
}

// Route endpoint receives intra-cluster messages destined for the nodes hosting the topic.
// Called by Hub.route channel consumer for messages send without attaching to topic first.
func (c *Cluster) Route(msg *ClusterRoute, rejected *bool) error {
	logError := func(err string) {
		sid := ""
		if msg.Sess != nil {
			sid = msg.Sess.Sid
		}
		logs.Warn.Println(err, sid)
		*rejected = true
	}

	*rejected = false
	if msg.Signature != c.ring.Load().Signature() {
		logError("cluster Route: session signature mismatch")
		return nil
	}

	if msg.SrvMsg == nil {
		// TODO: maybe panic here.
		logError("cluster Route: nil server message")
		return nil
	}

	select {
	case globals.hub.routeSrv <- msg.SrvMsg:
	default:
		return errors.New("cluster: route queue full")
	}
	return nil
}

// User cache & push notifications management. These are calls received by the Master from Proxy.
// The Proxy expects no payload to be returned by the master.

// UserCacheUpdate endpoint receives updates to user's cached values as well as sends push notifications.
func (c *Cluster) UserCacheUpdate(msg *UserCacheReq, rejected *bool) error {
	if msg.Gone {
		// User is deleted. Evict all user's sessions.
		globals.sessionStore.EvictUser(msg.UserId, "")

		if globals.cluster.isRemoteTopic(msg.UserId.UserId()) {
			// No need to delete user's cache if user is remote.
			return nil
		}
	}

	return usersRequestFromCluster(msg)
}

// Ping establishes a new incoming generation and detects process restarts.
func (c *Cluster) Ping(ping *ClusterPing, match *bool) error {
	if c.stopped.Load() {
		return errStaleGeneration
	}
	if ring := c.ring.Load(); ring != nil {
		*match = ping.Signature == ring.Signature()
	}
	node := c.nodes[ping.Node]
	if node == nil {
		logs.Warn.Println("cluster Ping from unknown node", ping.Node)
		return nil
	}

	// Sessions are created under muxLock, after checking the generation.
	node.muxLock.Lock()
	node.lock.Lock()
	restarted := node.fingerprint != 0 && node.fingerprint != ping.Fingerprint
	if !restarted && ping.Generation < node.peerGeneration {
		node.lock.Unlock()
		node.muxLock.Unlock()
		return errStaleGeneration
	}
	first := node.fingerprint == 0
	changed := restarted || !first && node.peerGeneration != ping.Generation
	node.peerGeneration = ping.Generation
	node.fingerprint = ping.Fingerprint
	endpoint := node.endpoint
	node.lock.Unlock()
	node.muxLock.Unlock()
	if restarted {
		if endpoint != nil {
			node.disconnect(endpoint)
		}
	}
	if changed {
		// The peer lost its connection to us, with any leaves underway, and
		// has reset its subscriptions. Release what was held for them.
		c.gcProxySessionsForNode(ping.Node)
		c.resetProxies()
	}
	if first || changed {
		// The peer is reachable, do not wait to dial it.
		select {
		case node.redial <- struct{}{}:
		default:
		}
	}

	return nil
}

// Sends user cache update to user's Master node where the cache actually resides.
// The request is extected to contain users who reside at remote nodes only.
func (c *Cluster) routeUserReq(req *UserCacheReq) error {
	// Index requests by cluster node.
	reqByNode := make(map[string]*UserCacheReq)

	if req.PushRcpt != nil {
		// Request to send push notifications. Create separate packets for each affected cluster node.
		for uid, recipient := range req.PushRcpt.To {
			n := c.nodeForTopic(uid.UserId())
			if n == nil {
				return errors.New("attempt to update user at a non-existent node (1)")
			}
			r := reqByNode[n.name]
			if r == nil {
				r = &UserCacheReq{
					PushRcpt: &push.Receipt{
						Payload: req.PushRcpt.Payload,
						To:      make(map[types.Uid]push.Recipient),
					},
					Node: c.thisNodeName,
				}
			}
			r.PushRcpt.To[uid] = recipient
			reqByNode[n.name] = r
		}
	} else if len(req.UserIdList) > 0 {
		// Request to add/remove some users from cache.
		for _, uid := range req.UserIdList {
			n := c.nodeForTopic(uid.UserId())
			if n == nil {
				return errors.New("attempt to update user at a non-existent node (2)")
			}
			r := reqByNode[n.name]
			if r == nil {
				r = &UserCacheReq{Node: c.thisNodeName, Inc: req.Inc}
			}
			r.UserIdList = append(r.UserIdList, uid)
			reqByNode[n.name] = r
		}
	} else if req.Gone {
		// Message that the user is deleted is sent to all nodes.
		r := &UserCacheReq{Node: c.thisNodeName, UserId: req.UserId, Gone: true}
		for _, n := range c.nodes {
			reqByNode[n.name] = r
		}
	}

	if len(reqByNode) > 0 {
		var last error
		for name, r := range reqByNode {
			if err := c.nodes[name].enqueue("Cluster.UserCacheUpdate", r); err != nil {
				last = err
			}
		}
		return last
	}

	// Update to cached values.
	n := c.nodeForTopic(req.UserId.UserId())
	if n == nil {
		return errors.New("attempt to update user at a non-existent node (3)")
	}
	req.Node = c.thisNodeName
	return n.enqueue("Cluster.UserCacheUpdate", req)
}

// Given topic name, find appropriate cluster node to route message to.
func (c *Cluster) nodeForTopic(topic string) *ClusterNode {
	key := c.ring.Load().Get(topic)
	if key == c.thisNodeName {
		logs.Err.Println("cluster: request to route to self")
		// Do not route to self
		return nil
	}

	node := c.nodes[key]
	if node == nil {
		logs.Warn.Println("cluster: no node for topic", topic, key)
	}
	return node
}

// TopicGone is called at the master of a topic which another node has deleted from the database.
func (c *Cluster) TopicGone(name string, unused *bool) error {
	if globals.hub.topicGet(name) == nil {
		return nil
	}
	select {
	case globals.hub.unreg <- &topicUnreg{rcptTo: name}:
		return nil
	default:
		return errors.New("cluster: hub is busy")
	}
}

// topicGone tells the master to unload the topic. It must not wait: called by the hub.
func (c *Cluster) topicGone(name string) {
	if !c.isRemoteTopic(name) {
		return
	}
	node := c.nodes[c.ring.Load().Get(name)]
	if node == nil {
		return
	}
	go func() {
		if err := node.call("Cluster.TopicGone", name, new(bool)); err != nil {
			logs.Warn.Println("cluster: master is not told about a deleted topic", name, err)
		}
	}()
}

// ClusterUserGone names a user who has deleted a P2P topic at a node where it was not loaded.
type ClusterUserGone struct {
	Instance string
	Final    bool
	handled  chan error
	Topic    string
	User     string
}

// UserGone is called at the master of a P2P topic: it must not serve a copy with the old members.
func (c *Cluster) UserGone(req *ClusterUserGone, unused *bool) error {
	t := globals.hub.topicGet(req.Topic)
	if t == nil || t.isProxy {
		return nil
	}
	timer := time.NewTimer(clusterRPCDeadline / 2)
	defer timer.Stop()
	req.handled = make(chan error, 1)
	select {
	case t.userGone <- req:
	case <-t.done:
		return nil
	case <-timer.C:
		return errors.New("cluster: topic is busy")
	}
	select {
	case err := <-req.handled:
		return err
	case <-t.done:
		return nil
	case <-timer.C:
		return errors.New("cluster: topic is busy")
	}
}

// Called from the hub. Only the RPC goroutine may wait for the topic actor.
func (c *Cluster) userGone(name string, uid types.Uid, change types.ChatDeletion, done func(error)) {
	if !c.isRemoteTopic(name) {
		done(nil)
		return
	}
	go func() {
		req := &ClusterUserGone{Topic: name, User: uid.UserId(), Instance: change.Instance, Final: change.Final}
		// A failed notification cannot undo the commit. Complete the client request
		// once, then retry in the background to evict any still-attached devices.
		for attempt := 0; attempt < 3; attempt++ {
			if attempt != 0 {
				time.Sleep(time.Duration(attempt) * clusterRPCDeadline / 2)
			}
			node := c.nodes[c.ring.Load().Get(name)]
			var err error
			if node == nil {
				err = errors.New("cluster: no master")
			} else {
				err = node.call("Cluster.UserGone", req, new(bool))
			}
			if attempt == 0 {
				done(err)
			}
			if err == nil {
				return
			}
		}
	}()
}

// registerGobTypes lists everything a packet may have in a field of type any. A packet
// with any other type cannot be sent to another node: encoding fails and cuts the link.
func registerGobTypes() {
	gob.Register([]any{})
	gob.Register(map[string]any{})
	gob.Register(map[string]int{})
	gob.Register(map[string]string{})
	gob.Register(MsgAccessMode{})
	gob.Register(json.RawMessage{})
	gob.Register([]MsgRange{})
}

// isRemoteTopic checks if the given topic is handled by this node or a remote node.
func (c *Cluster) isRemoteTopic(topic string) bool {
	if c == nil {
		// Cluster not initialized, all topics are local
		return false
	}
	return c.ring.Load().Get(topic) != c.thisNodeName
}

// genLocalTopicName is just like genTopicName(), but the generated name belongs to the current cluster node.
func (c *Cluster) genLocalTopicName() string {
	topic := genTopicName()
	if c == nil {
		// Cluster not initialized, all topics are local
		return topic
	}

	// TODO: if cluster is large it may become too inefficient.
	for c.ring.Load().Get(topic) != c.thisNodeName {
		topic = genTopicName()
	}
	return topic
}

// isPartitioned checks if the cluster is partitioned due to network or other failure and if the
// current node is a part of the smaller partition.
func (c *Cluster) isPartitioned() bool {
	if c != nil && c.stopped.Load() {
		return true
	}
	if c == nil || c.fo == nil {
		// Cluster not initialized or failover disabled therefore not partitioned.
		return false
	}

	c.fo.activeNodesLock.RLock()
	result := (len(c.nodes)+1)/2 >= len(c.fo.activeNodes) || !slices.Contains(c.fo.activeNodes, c.thisNodeName)
	c.fo.activeNodesLock.RUnlock()

	ring := c.ring.Load()
	// The fence goes up before the quorum returns, so check it last.
	return result || ring == nil || !c.hasQuorum(ring.Signature()) || c.fenced()
}

// hasQuorum tells if this node and the peers are a majority. Given an ownership
// map, only those count which cannot have confirmed another one within a lease:
// they may be still connected to its owners, who don't know about the change.
func (c *Cluster) hasQuorum(signature string) bool {
	if signature != "" && time.Since(c.lease.adoptedAt()) < clusterLease {
		return false
	}
	live := 1
	for _, n := range c.nodes {
		ack := n.lastAck.Load()
		if ack != nil && time.Since(ack.at) < clusterLease &&
			(signature == "" || ack.signature == signature && time.Since(ack.since) >= clusterLease) {
			live++
		}
	}
	return live > (len(c.nodes)+1)/2
}

func (c *Cluster) makeClusterReq(reqType ProxyReqType, msg *ClientComMessage, topic string, sess *Session) *ClusterReq {
	req := &ClusterReq{
		Node:        c.thisNodeName,
		Signature:   c.ring.Load().Signature(),
		Fingerprint: c.fingerprint,
		ReqType:     reqType,
		RcptTo:      topic,
	}

	var uid types.Uid

	if msg != nil {
		req.CliMsg = msg
		uid = types.ParseUserId(req.CliMsg.AsUser)
	}

	if sess != nil {
		if uid.IsZero() {
			uid = sess.uid
		}

		req.Sess = &ClusterSess{
			Uid:         uid,
			AuthLvl:     sess.authLvl,
			RemoteAddr:  sess.remoteAddr,
			UserAgent:   sess.userAgent,
			Ver:         sess.ver,
			Lang:        sess.lang,
			CountryCode: sess.countryCode,
			DeviceID:    sess.deviceID,
			Platform:    sess.platf,
			Sid:         sess.sid,
			Background:  sess.background,
		}
	}
	return req
}

// Forward client request message from the Topic Proxy to the Topic Master (cluster node which owns the topic).
func (c *Cluster) routeToTopicMaster(reqType ProxyReqType, msg *ClientComMessage, topic string, sess *Session) error {
	if c == nil {
		// Cluster may be nil due to shutdown.
		return nil
	}

	if sess != nil && reqType != ProxyReqLeave {
		if atomic.LoadInt32(&sess.terminating) > 0 {
			// The session is terminating.
			// Do not forward any requests except "leave" to the topic master.
			return nil
		}
	}

	req := c.makeClusterReq(reqType, msg, topic, sess)

	// Find the cluster node which owns the topic, then forward to it.
	n := c.nodeForTopic(topic)
	if n == nil {
		return errors.New("node for topic not found")
	}
	return n.proxyToMasterAsync(req)
}

// Forward server response message to the node that owns topic.
func (c *Cluster) routeToTopicIntraCluster(topic string, msg *ServerComMessage, sess *Session) error {
	if c == nil {
		// Cluster may be nil due to shutdown.
		return nil
	}

	n := c.nodeForTopic(topic)
	if n == nil {
		return errors.New("node for topic not found (intra)")
	}

	route := &ClusterRoute{
		Node:        c.thisNodeName,
		Signature:   c.ring.Load().Signature(),
		Fingerprint: c.fingerprint,
		SrvMsg:      msg,
	}

	if sess != nil {
		route.Sess = &ClusterSess{Sid: sess.sid}
	}
	return n.route(route)
}

// Topic proxy terminated. Inform remote Master node that the proxy is gone.
func (c *Cluster) topicProxyGone(topicName string) error {
	if c == nil {
		// Cluster may be nil due to shutdown.
		return nil
	}

	// Find the cluster node which owns the topic, then forward to it.
	n := c.nodeForTopic(topicName)
	if n == nil {
		return errors.New("node for topic not found")
	}

	req := c.makeClusterReq(ProxyReqLeave, nil, topicName, nil)
	req.Gone = true
	return n.proxyToMasterAsync(req)
}

// Returns snowflake worker id.
func clusterInit(configString json.RawMessage, self *string) int {
	if globals.cluster != nil {
		logs.Err.Fatal("Cluster already initialized.")
	}

	// Registering variables even if it's a standalone server. Otherwise monitoring software will
	// complain about missing vars.

	// 1 if this node is cluster leader, 0 otherwise
	statsRegisterInt("ClusterLeader")
	// Total number of nodes configured
	statsRegisterInt("TotalClusterNodes")
	// Number of nodes currently believed to be up.
	statsRegisterInt("LiveClusterNodes")

	// This is a standalone server, not initializing
	if len(configString) == 0 {
		logs.Info.Println("Cluster: running as a standalone server.")
		return 1
	}

	var config clusterConfig
	if err := json.Unmarshal(configString, &config); err != nil {
		logs.Err.Fatal(err)
	}

	thisName := *self
	if thisName == "" {
		thisName = config.ThisName
	}

	// Name of the current node is not specified: clustering disabled.
	if thisName == "" {
		logs.Info.Println("Cluster: running as a standalone server.")
		return 1
	}

	registerGobTypes()

	if config.NumProxyEventGoRoutines != 0 {
		logs.Warn.Println("Cluster config: field num_proxy_event_goroutines is deprecated.")
	}

	globals.cluster = &Cluster{
		thisNodeName: thisName,
		fingerprint:  time.Now().UnixNano(),
		nodes:        make(map[string]*ClusterNode),
	}

	var nodeNames []string
	for _, host := range config.Nodes {
		nodeNames = append(nodeNames, host.Name)

		if host.Name == thisName {
			globals.cluster.listenOn = host.Addr
			// Don't create a cluster member for this local instance
			continue
		}

		globals.cluster.nodes[host.Name] = &ClusterNode{
			owner:   globals.cluster,
			address: host.Addr,
			name:    host.Name,
			done:    make(chan bool, 1),
			redial:  make(chan struct{}, 1),
			msess:   make(map[string]struct{}),
		}
	}

	if len(globals.cluster.nodes) == 0 {
		// Cluster needs at least two nodes.
		logs.Err.Fatal("Cluster: invalid cluster size: 1")
	}

	if len(globals.cluster.nodes)%2 == 1 {
		// Even number of cluster nodes (self + odd number).
		logs.Warn.Println("Cluster: use odd number of cluster nodes")
	}

	if config.Failover != nil && config.Failover.Enabled {
		if err := config.Failover.validate(); err != nil {
			logs.Err.Fatal(err)
		}
	}
	if !globals.cluster.failoverInit(config.Failover) {
		globals.cluster.rehash(nil)
	}

	if err := globals.cluster.configureProtocol(); err != nil {
		logs.Err.Fatal(err)
	}
	sort.Strings(nodeNames)
	workerId := sort.SearchStrings(nodeNames, thisName) + 1

	statsSet("TotalClusterNodes", int64(len(globals.cluster.nodes)+1))

	return workerId
}

// Proxied session is being closed at the Master node.
func (sess *Session) closeRPC() {
	if sess.isMultiplex() {
		logs.Info.Println("cluster: session proxy closed", sess.sid)
	}
}

// Start accepting connections.
func (c *Cluster) start() {
	addr, err := net.ResolveTCPAddr("tcp", c.listenOn)
	if err != nil {
		logs.Err.Fatal(err)
	}

	c.inbound, err = net.ListenTCP("tcp", addr)

	if err != nil {
		logs.Err.Fatal(err)
	}

	var bufferSize = clusterProxyToMasterBuffer
	if len(c.nodes) > 2 {
		// Expand the buffer for larger (>3 node) clusters.
		bufferSize += clusterProxyToMasterBufferPerNode * (len(c.nodes) - 2)
	}
	for _, n := range c.nodes {
		n.p2mSender = newForwardQueue(bufferSize)
		n.replies = make(chan *Session, 1024)
		n.routes = make(chan peerRequest, 1024)
		for range 5 {
			go n.sendReplies()
		}
		go n.sendRoutes()
		go n.probe()
		go n.reconnect()
		go n.p2mSenderLoop()
	}

	if c.fo != nil {
		go c.run()
	}

	go c.acceptCluster()

	logs.Info.Printf("Cluster of %d nodes initialized, node '%s' is listening on [%s]", len(globals.cluster.nodes)+1,
		globals.cluster.thisNodeName, c.listenOn)
}

func (c *Cluster) shutdown() {
	if c == nil || c.stopped.Swap(true) {
		return
	}
	for _, n := range c.nodes {
		close(n.done)
	}

	c.inbound.Close()

	if c.fo != nil {
		c.fo.done <- true
	}

	for _, n := range c.nodes {
		n.failLink()
		if incoming := n.incoming.Load(); incoming != nil {
			incoming.Close()
		}
	}

	logs.Info.Println("Cluster shut down")
}

// Recalculate the ring hash using provided list of nodes or only nodes in a non-failed state.
// Returns the list of nodes used for ring hash.
func (c *Cluster) rehash(nodes []string) []string {
	ring := rh.New(clusterHashReplicas, nil)

	var ringKeys []string

	if nodes == nil {
		for _, node := range c.nodes {
			ringKeys = append(ringKeys, node.name)
		}
		ringKeys = append(ringKeys, c.thisNodeName)
	} else {
		ringKeys = append(ringKeys, nodes...)
	}
	ring.Add(ringKeys...)

	if old := c.ring.Load(); old != nil && old.Signature() != ring.Signature() {
		// Before the new map is visible to peers.
		now := time.Now()
		c.lease.adopted.Store(&now)
		if recoveryTrace {
			logs.Info.Println("recovery: ring", len(ringKeys))
		}
	}
	c.ring.Store(ring)

	return ringKeys
}

// resetProxies makes proxy topics compare their master and its link with the
// current ones, see Topic.syncMaster. It is called after either has changed:
// a different owner after Cluster.rehash(), a replaced link in any direction.
// TODO: consider resubscribing to topics instead of forcing sessions to resubscribe.
func (c *Cluster) resetProxies() {
	globals.hub.topics.Range(func(_, v any) bool {
		topic := v.(*Topic)
		// Session membership belongs to runProxy. Never iterate its map
		// from an RPC or election goroutine. A pending signal is enough:
		// the topic reads the state after receiving it.
		select {
		case topic.masterReset <- struct{}{}:
		default:
		}
		return true
	})
}

// gcProxySessionsForNode terminates orphaned proxy sessions at a master node for the given node.
// For example, a remote node is restarted or the cluster is rehashed without the node.
func (c *Cluster) gcProxySessionsForNode(node string) {
	n := c.nodes[node]
	n.muxLock.Lock()
	defer n.muxLock.Unlock()
	n.lock.Lock()
	msess := n.msess
	n.msess = make(map[string]struct{})
	n.lock.Unlock()
	for sid := range msess {
		if sess := globals.sessionStore.Get(sid); sess != nil {
			sess.finishMux()
		}
	}
}

// clusterWriteLoop implements write loop for multiplexing (proxy) session at a node which hosts master topic.
// The session is a multiplexing session, i.e. it handles requests for multiple sessions at origin.
// At most one worker runs it at a time, the holder of clusterWriting.
func (sess *Session) clusterWriteLoop(forTopic string) {
	for sent := 0; ; {
		for len(sess.unsent) > 0 {
			if sent >= clusterWriteBurst {
				// A long history must not hold up other topics.
				sess.clusterWriting.Store(false)
				sess.scheduleClusterWriteLoop()
				return
			}
			// Wait for acceptance into the proxy FIFO before sending the
			// next packet. net/rpc otherwise dispatches handlers concurrently.
			var unused bool
			err := sess.clnode.call("Cluster.TopicProxy", sess.unsent[0], &unused)
			if isPeerError(err, errProxyBusy) {
				// Keep the reply, but not the worker, until there is room.
				time.AfterFunc(clusterBusyRetry, func() {
					sess.clusterWriting.Store(false)
					sess.scheduleClusterWriteLoop()
				})
				return
			}
			if err != nil {
				// The link was replaced, which resets the proxy as well.
				logs.Warn.Printf("cluster: response to proxy failed \"%s\": %s", sess.sid, err.Error())
				sess.finishMux()
				return
			}
			if sess.drain != nil {
				sess.drain.answered(sess.unsent[0].OrigSid, sess.unsent[0].SrvMsg)
			}
			historyMemory.free(sess.unsent[0].Batch...)
			sess.unsent[0] = nil
			sess.unsent = sess.unsent[1:]
			sent++
		}

		// Deliver everything queued before acting on termination.
		select {
		case msg, ok := <-sess.send:
			if !ok {
				// channel closed
				sess.finishMux()
				return
			}
			sess.unsent = sess.clusterResponses(msg, forTopic)
			continue
		default:
		}

		select {
		case msg := <-sess.stop:
			if msg == nil {
				// Terminating multiplexing session.
				sess.finishMux()
				return
			}
			// There are two cases of msg != nil:
			//  * user is being deleted
			//  * node shutdown
			// In both cases the msg does not need to be forwarded to the proxy.

		case <-sess.detach:
			sess.finishMux()
			return
		default:
			if sess.closing.Load() {
				if len(sess.send) > 0 {
					continue
				}
				if sess.resetSent {
					sess.finishMux()
					return
				}
				// The last packet. Requests of this proxy are refused until
				// it is accepted, so it cannot reset a later subscription.
				sess.resetSent = true
				reset := sess.clusterResponse(forTopic)
				reset.Reset, reset.ResetChan = true, types.IsChannel(sess.sid)
				sess.unsent = []*ClusterResp{reset}
				continue
			}
			// Release ownership, then recheck for work queued between the
			// empty select and the store. A concurrent scheduler may win.
			sess.clusterWriting.Store(false)
			if (len(sess.send) > 0 || len(sess.stop) > 0 || len(sess.detach) > 0 || sess.closing.Load()) &&
				sess.clusterWriting.CompareAndSwap(false, true) {
				continue
			}
			return
		}
	}
}

func (sess *Session) clusterResponse(forTopic string) *ClusterResp {
	response := &ClusterResp{Generation: sess.peerGeneration, ReqGeneration: sess.reqGeneration, RcptTo: forTopic}
	if c := sess.clnode.owner; c != nil {
		response.Node = c.thisNodeName
		response.Fingerprint = c.fingerprint
	}
	return response
}

// clusterResponses wraps one item of the outbound queue for the proxy.
func (sess *Session) clusterResponses(item any, forTopic string) []*ClusterResp {
	if batch, ok := item.([]*ServerComMessage); ok {
		return sess.clusterBatch(batch, forTopic)
	}
	srvMsg := item.(*ServerComMessage)
	response := sess.clusterResponse(forTopic)
	response.SrvMsg = srvMsg
	if srvMsg.sess == nil {
		response.OrigSid = "*"
	} else {
		response.OrigReqType = srvMsg.sess.proxyReq
		response.OrigSid = srvMsg.sess.sid
		response.OrigBackground = srvMsg.sess.background
		srvMsg.AsUser = srvMsg.sess.uid.UserId()

		switch srvMsg.sess.proxyReq {
		case ProxyReqJoin, ProxyReqLeave, ProxyReqMeta, ProxyReqBgSession, ProxyReqMeUserAgent, ProxyReqCall:
		// Do nothing
		case ProxyReqBroadcast, ProxyReqNone:
			if srvMsg.Data != nil || srvMsg.Pres != nil || srvMsg.Info != nil {
				response.OrigSid = "*"
			} else if srvMsg.Ctrl == nil {
				logs.Warn.Println("cluster: request type not set in clusterWriteLoop", sess.sid,
					srvMsg.describe(), "src_sid:", srvMsg.sess.sid)
			}
		default:
			logs.Err.Panicln("cluster: unknown request type in clusterWriteLoop", srvMsg.sess.proxyReq)
		}
	}
	srvMsg.RcptTo = forTopic
	return []*ClusterResp{response}
}

// clusterBatch splits a history reply. The proxy joins the parts again, so the
// client's queue gets one item, same as when the topic is hosted locally.
func (sess *Session) clusterBatch(batch []*ServerComMessage, forTopic string) []*ClusterResp {
	var parts []*ClusterResp
	for len(batch) > 0 {
		count, size := 0, 0
		for count < len(batch) && count < clusterBatchCount {
			if data := batch[count].Data; data != nil {
				size += historySize(data.Head, data.Content)
			}
			if count > 0 && size > clusterBatchBytes {
				break
			}
			count++
		}
		part := sess.clusterResponse(forTopic)
		part.OrigReqType, part.OrigSid = batch[0].sess.proxyReq, batch[0].sess.sid
		part.Batch, part.More = batch[:count], count < len(batch)
		parts = append(parts, part)
		batch = batch[count:]
	}
	return parts
}

// contentSize estimates how much memory a value takes.
func contentSize(v any) int {
	total := 16
	switch v := v.(type) {
	case string:
		total += len(v)
	case json.RawMessage:
		total += len(v)
	case []any:
		for _, item := range v {
			total += contentSize(item)
		}
	case map[string]any:
		for key, item := range v {
			total += len(key) + contentSize(item)
		}
	}
	return total
}
