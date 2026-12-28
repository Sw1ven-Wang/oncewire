package main

import (
	"bufio"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/tinode/chat/server/logs"
)

const clusterProtocol = 2

var clusterMinimum = 1

// Keep the original Ping descriptor for links negotiated at protocol 1.
type ClusterPingV2 struct {
	Signature     string
	Generation    uint64
	Node          string
	Fingerprint   int64
	SchemaAtStart int
}

func (n *ClusterNode) pingFor(p *ClusterPing, wire int) any {
	if wire < 2 {
		return p
	}
	return &ClusterPingV2{p.Signature, p.Generation, p.Node, p.Fingerprint, n.owner.bootSchema}
}

type clusterRelease struct {
	Protocol, Minimum, Floor int
	Build                    string
}

type ClusterHello struct {
	Node, Target string
	Fingerprint  int64
	Generation   uint64
	Release      clusterRelease
}

func (v clusterRelease) String() string {
	return fmt.Sprintf("protocol=%d min=%d floor=%d build=%q", v.Protocol, v.Minimum, v.Floor, v.Build)
}

func (v clusterRelease) contains(protocol int) bool {
	return protocol >= v.Floor && protocol-v.Floor <= 1
}

// Reject malformed declarations, even if the two windows happen to overlap.
func (v clusterRelease) valid() bool {
	return v.Minimum > 0 && v.Minimum <= v.Protocol && (v.Floor == 0 || v.Floor > 0 && v.contains(v.Protocol)) && len(v.Build) <= 128
}

func (v clusterRelease) negotiate(peer clusterRelease) (int, string) {
	switch {
	case !v.valid() || !peer.valid():
		return 0, "invalid"
	case v.Floor == 0 || peer.Floor == 0:
		if v.Floor != peer.Floor || v.Protocol != peer.Protocol || v.Build != peer.Build {
			return 0, "build"
		}
	case !v.contains(peer.Protocol) || !peer.contains(v.Protocol):
		return 0, "window"
	}
	wire := min(v.Protocol, peer.Protocol)
	if wire < max(v.Minimum, peer.Minimum) {
		return 0, "minimum"
	}
	return wire, ""
}

func (c *Cluster) configureProtocol() error {
	v := clusterRelease{Protocol: clusterProtocol, Minimum: clusterMinimum, Build: buildstamp}
	if v.Build == "" || v.Build == "undef" {
		v.Build = "undef"
		logs.Warn.Println("cluster: missing build ID, development builds compare equal")
	}
	if raw := os.Getenv("ONCEWIRE_ROLLING_FLOOR"); raw != "" {
		floor, err := strconv.Atoi(raw)
		if err != nil || floor <= 0 || c.fo == nil || len(c.nodes) != 2 {
			return errors.New("rolling requires a positive floor and three failover nodes")
		}
		v.Floor = floor
	}
	if !v.valid() {
		// A misplaced image must remain observable without admitting any peer.
		logs.Warn.Println("cluster: incompatible local declaration", v)
	}
	c.release = v
	logs.Info.Println("cluster: local", v)
	return nil
}

func (n *ClusterNode) reject(reason string, remote clusterRelease) {
	metrics.incompatible.WithLabelValues(reason).Inc()
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.refusal != reason || time.Since(n.warned) >= time.Minute {
		logs.Warn.Printf("cluster: refused %s reason=%s local=(%s) remote=(%s)", n.name, reason, n.owner.release, remote)
		n.warned = time.Now()
	}
	n.refusal = reason
}

func (n *ClusterNode) hello(client *rpc.Client, gen uint64) (clusterRelease, int, bool) {
	c := n.owner
	req := ClusterHello{c.thisNodeName, n.name, c.fingerprint, gen, c.release}
	var res ClusterHello
	if err := boundedCall(client, "Cluster.Hello", &req, &res); err != nil {
		if strings.Contains(err.Error(), "can't find method Cluster.Hello") {
			n.reject("legacy", clusterRelease{})
		}
		return clusterRelease{}, 0, false
	}
	wire, reason := c.release.negotiate(res.Release)
	if res.Node != n.name || res.Target != c.thisNodeName || res.Fingerprint == 0 || res.Generation != gen {
		reason = "identity"
	}
	if reason != "" {
		n.reject(reason, res.Release)
		return res.Release, 0, false
	}
	return res.Release, wire, true
}

// Read the first two calls synchronously. ServeCodec otherwise dispatches
// handlers concurrently, including requests pipelined before the handshake.
type clusterCodec struct {
	net.Conn
	dec    *gob.Decoder
	enc    *gob.Encoder
	out    *bufio.Writer
	hello  ClusterHello
	node   *ClusterNode
	schema int
}

func (p *clusterCodec) ReadRequestHeader(r *rpc.Request) error { return p.dec.Decode(r) }
func (p *clusterCodec) ReadRequestBody(body any) error {
	if err := p.dec.Decode(body); err != nil {
		return err
	}
	if p.node.incoming.Load() != p {
		return errStaleGeneration
	}
	h := &p.hello
	name := h.Node
	switch m := body.(type) {
	case *ClusterPingV2:
		if m.Generation != h.Generation || m.Fingerprint != h.Fingerprint {
			return errStaleGeneration
		}
		name = m.Node
	case *ClusterReq:
		if m.Generation != h.Generation || m.Fingerprint != h.Fingerprint {
			return errStaleGeneration
		}
		name = m.Node
	case *ClusterResp:
		if m.Generation != h.Generation || m.Fingerprint != h.Fingerprint {
			return errStaleGeneration
		}
		name = m.Node
	case *ClusterRoute:
		if m.Fingerprint != h.Fingerprint {
			return errStaleGeneration
		}
		name = m.Node
	case *UserCacheReq:
		name = m.Node
	case *ClusterVoteRequest:
		if p.node.owner.fo == nil {
			return errStaleGeneration
		}
		name = m.Node
	case *ClusterHealth:
		if p.node.owner.fo == nil {
			return errStaleGeneration
		}
		name = m.Leader
	}
	if name != h.Node {
		return errStaleGeneration
	}
	return nil
}

func (p *clusterCodec) WriteResponse(r *rpc.Response, body any) error {
	err := p.enc.Encode(r)
	if err == nil {
		err = p.enc.Encode(body)
	}
	if err == nil {
		err = p.out.Flush()
	}
	if err != nil {
		p.Close()
	}
	return err
}

// Only the first Ping may change identity. A delayed heartbeat from an old
// socket must never reinstall a prior process after a replacement.
type clusterRPC struct{ *Cluster }

func (s clusterRPC) Ping(ping *ClusterPingV2, match *bool) error {
	if s.stopped.Load() {
		return errStaleGeneration
	}
	*match = ping.Signature == s.ring.Load().Signature()
	return nil
}

func (c *Cluster) serveCluster(conn net.Conn, server *rpc.Server) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * clusterRPCDeadline))
	out := bufio.NewWriter(conn)
	p := &clusterCodec{Conn: conn, dec: gob.NewDecoder(conn), out: out, enc: gob.NewEncoder(out)}
	var req rpc.Request
	if p.ReadRequestHeader(&req) != nil {
		return
	}
	if req.ServiceMethod != "Cluster.Hello" {
		// Drain the legacy request so a close does not discard the error reply.
		if p.dec.Decode(nil) != nil {
			return
		}
		metrics.incompatible.WithLabelValues("legacy").Inc()
		p.WriteResponse(&rpc.Response{Seq: req.Seq, ServiceMethod: req.ServiceMethod, Error: "cluster: Hello required"}, struct{}{})
		return
	}
	if p.dec.Decode(&p.hello) != nil {
		return
	}
	h := p.hello
	n := c.nodes[h.Node]
	reply := ClusterHello{c.thisNodeName, h.Node, c.fingerprint, h.Generation, c.release}
	if p.WriteResponse(&rpc.Response{Seq: req.Seq, ServiceMethod: req.ServiceMethod}, &reply) != nil || n == nil {
		return
	}
	wire, reason := c.release.negotiate(h.Release)
	if h.Target != c.thisNodeName || h.Fingerprint == 0 || h.Generation == 0 {
		reason = "identity"
	}
	if reason != "" {
		n.reject(reason, h.Release)
		return
	}
	p.node = n
	var first rpc.Request
	var ping ClusterPingV2
	if p.ReadRequestHeader(&first) != nil || first.ServiceMethod != "Cluster.Ping" || p.dec.Decode(&ping) != nil ||
		ping.Node != h.Node || ping.Generation != h.Generation || ping.Fingerprint != h.Fingerprint {
		return
	}
	if (wire < 2 && ping.SchemaAtStart != 0) || (wire >= 2 && ping.SchemaAtStart <= 0) {
		return
	}
	p.schema = ping.SchemaAtStart
	var match bool
	n.install.Lock()
	err := c.Ping(&ClusterPing{Signature: ping.Signature, Generation: ping.Generation, Node: ping.Node, Fingerprint: ping.Fingerprint}, &match)
	if err == nil {
		metrics.peerSchema.WithLabelValues(n.name).Set(float64(p.schema))
		if old := n.incoming.Swap(p); old != nil {
			old.Close()
		}
	}
	n.install.Unlock()
	if err != nil {
		return
	}
	defer func() {
		n.install.Lock()
		if n.incoming.CompareAndSwap(p, nil) {
			metrics.peerSchema.WithLabelValues(n.name).Set(0)
		}
		n.install.Unlock()
	}()
	if p.WriteResponse(&rpc.Response{Seq: first.Seq, ServiceMethod: first.ServiceMethod}, match) != nil {
		return
	}
	conn.SetDeadline(time.Time{})
	server.ServeCodec(p)
}

func (c *Cluster) acceptCluster() {
	server := rpc.NewServer()
	if err := server.RegisterName("Cluster", clusterRPC{c}); err != nil {
		logs.Err.Fatal(err)
	}
	for {
		conn, err := c.inbound.Accept()
		if err != nil {
			return
		}
		go c.serveCluster(conn, server)
	}
}

// Internal deployment checks must inspect the actual lease, not just the
// smoothed readiness probe. Never expose this handler through the gateway.
func (c *Cluster) protocolStatus(w http.ResponseWriter, r *http.Request) {
	type peer struct {
		Release clusterRelease
		Wire    int
		Refusal string
		Stable  bool
		Schema  int
	}
	ring := c.ring.Load()
	peers := make(map[string]peer, len(c.nodes))
	for name, n := range c.nodes {
		n.lock.Lock()
		ack := n.lastAck.Load()
		in := n.incoming.Load()
		stable := n.connected && in != nil && in.hello.Release == n.remote && ack != nil && ack.signature == ring.Signature() &&
			time.Since(ack.at) < clusterLease && time.Since(ack.since) >= clusterLease
		var schema int
		if in != nil {
			schema = in.schema
		}
		peers[name] = peer{n.remote, n.wire, n.refusal, stable, schema}
		n.lock.Unlock()
	}
	status := map[string]any{"Node": c.thisNodeName, "Release": c.release, "Peers": peers, "Ring": ring.Signature(), "Members": ring.Len() / clusterHashReplicas,
		"Writable": !c.isPartitioned() && c.leaseHeld()}
	if name := r.URL.Query().Get("topic"); name != "" {
		status["Owner"] = ring.Get(name)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}
