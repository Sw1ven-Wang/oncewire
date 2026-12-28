package main

import (
	"net"
	"net/rpc"
	"testing"
	"time"
)

func clusterPipe(t *testing.T, c *Cluster) *rpc.Client {
	t.Helper()
	s := rpc.NewServer()
	if err := s.RegisterName("Cluster", clusterRPC{c}); err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	done := make(chan struct{})
	go func() { c.serveCluster(b, s); close(done) }()
	cli := rpc.NewClient(a)
	t.Cleanup(func() { cli.Close(); <-done })
	return cli
}

func TestLegacyPingCannotJoin(t *testing.T) {
	c, _ := testCluster(t)
	c.release = clusterRelease{1, 1, 1, "bridge"}
	ping := &ClusterPing{Node: "b", Generation: 1, Fingerprint: 2, Signature: c.ring.Load().Signature()}
	for proc, body := range map[string]any{"Ping": ping, "Vote": &ClusterVoteRequest{Node: "b", Term: 17}, "Health": &ClusterHealth{Leader: "b"}, "TopicMaster": &ClusterReq{}, "TopicProxy": &ClusterResp{}, "TopicGone": "grpX", "UserGone": &ClusterUserGone{}, "Route": &ClusterRoute{}, "UserCacheUpdate": &UserCacheReq{}} {
		if err := boundedCall(clusterPipe(t, c), "Cluster."+proc, body, new(bool)); err == nil {
			t.Errorf("unnegotiated %s acknowledged", proc)
		}
	}
	if c.linkTo("b") != (clusterLink{}) {
		t.Error("legacy peer changed incoming identity")
	}
	// The opposite direction, against the actual old set of exported methods.
	cli := peerNode(t, c).endpoint
	if _, _, ok := c.nodes["b"].hello(cli, 1); ok || c.nodes["b"].refusal != "legacy" {
		t.Fatal("accepted server without Hello")
	}
}

func TestConnectionIdentity(t *testing.T) {
	c, _ := testCluster(t)
	c.fingerprint = 24
	c.release = clusterRelease{1, 1, 1, "bridge"}
	h := ClusterHello{"b", "a", 33, 1, clusterRelease{2, 1, 1, "next"}}
	setup := func(h ClusterHello) *rpc.Client {
		cli := clusterPipe(t, c)
		var res ClusterHello
		if err := boundedCall(cli, "Cluster.Hello", &h, &res); err != nil || res.Release != c.release {
			t.Fatal(err, res)
		}
		return cli
	}
	p := &ClusterPing{Signature: c.ring.Load().Signature(), Node: h.Node, Fingerprint: h.Fingerprint, Generation: 1}
	bad := h
	bad.Release.Minimum = 2
	if boundedCall(setup(bad), "Cluster.Ping", p, new(bool)) == nil {
		t.Fatal("accepted incompatible")
	}
	if boundedCall(setup(h), "Cluster.TopicGone", "grpX", new(bool)) == nil {
		t.Fatal("business before initial ping")
	}
	if c.linkTo("b") != (clusterLink{}) {
		t.Fatal("changed generation before first ping")
	}
	first := setup(h)
	var ok bool
	if err := boundedCall(first, "Cluster.Ping", p, &ok); err != nil || !ok {
		t.Fatal(err)
	}
	if err := boundedCall(first, "Cluster.Ping", p, &ok); err != nil || !ok {
		t.Fatal(err)
	}
	if err := boundedCall(first, "Cluster.TopicGone", "grpX", new(bool)); err != nil {
		t.Fatal(err)
	}
	for proc, body := range map[string]any{"Ping": &ClusterPing{Node: "c", Generation: 1, Fingerprint: 33}, "Vote": &ClusterVoteRequest{Node: "c", Term: 17}, "Health": &ClusterHealth{Leader: "c"}, "Route": &ClusterRoute{Node: "b", Fingerprint: 31}, "UserCacheUpdate": &UserCacheReq{Node: "c"}, "TopicMaster": &ClusterReq{Node: "b", Generation: 2, Fingerprint: 33}, "TopicProxy": &ClusterResp{Node: "c", Generation: 1, Fingerprint: 33}} {
		if err := boundedCall(first, "Cluster."+proc, body, new(bool)); !isPeerError(err, errStaleGeneration) {
			t.Errorf("wrong source %s: %v", proc, err)
		}
	}
	h.Generation++
	p.Generation++
	next := setup(h)
	if err := boundedCall(next, "Cluster.Ping", p, &ok); err != nil || !ok {
		t.Fatal(err)
	}
	if boundedCall(first, "Cluster.TopicGone", "grpX", new(bool)) == nil {
		t.Fatal("replaced socket still usable")
	}
}

func TestRollWindows(t *testing.T) {
	one := clusterRelease{1, 1, 1, "n"}
	two := clusterRelease{2, 1, 1, "next"}
	raised := clusterRelease{2, 1, 2, "next"}
	three := clusterRelease{3, 2, 2, "future"}
	off := clusterRelease{1, 1, 0, "n"}
	for _, test := range []struct {
		a, b clusterRelease
		want int
	}{
		{one, one, 1}, {one, two, 1}, {two, two, 2}, {one, clusterRelease{2, 2, 1, "bad"}, 0},
		{one, raised, 0}, {two, raised, 2}, {raised, three, 2}, {two, three, 0}, {one, three, 0},
		{off, off, 1}, {off, one, 0}, {off, clusterRelease{1, 1, 0, "diff"}, 0}, {one, clusterRelease{1, 1, 1, "diff"}, 1},
		{one, clusterRelease{}, 0}, {one, clusterRelease{3, 1, 1, "bad"}, 0},
	} {
		l, _ := test.a.negotiate(test.b)
		r, _ := test.b.negotiate(test.a)
		if l != test.want || r != l {
			t.Errorf("%v %v got %d/%d", test.a, test.b, l, r)
		}
	}
}

// A window change can make A--B--C reachable without A--C. Check every
// combination of full and reduced maps. B may confirm either side, never
// both distinct maps within a lease.
func TestRollPartialGraph(t *testing.T) {
	releases := []clusterRelease{{1, 1, 1, "n"}, {2, 1, 1, "next"}, {2, 1, 2, "next"}}
	names := []string{"a", "b", "c"}
	for _, a := range [][]string{names, names[:2]} {
		for _, b := range [][]string{names, names[:2], names[1:]} {
			for _, d := range [][]string{names, names[1:]} {
				nodes := make([]*Cluster, 3)
				for i, m := range [][]string{a, b, d} {
					c := &Cluster{thisNodeName: names[i], fo: &clusterFailover{activeNodes: m}, nodes: map[string]*ClusterNode{}}
					c.rehash(m)
					c.lease.until = time.Now().Add(clusterLease)
					nodes[i] = c
				}
				for i, c := range nodes {
					for j, peer := range nodes {
						if i == j {
							continue
						}
						n := &ClusterNode{}
						c.nodes[names[j]] = n
						if v, _ := releases[i].negotiate(releases[j]); v > 0 {
							n.lastAck.Store(&peerAck{at: time.Now(), signature: peer.ring.Load().Signature(), since: time.Now().Add(-2 * clusterLease)})
						}
					}
				}
				for _, topic := range []string{"grpA", "grpB", "grpC", "grpD", "grpE", "grpF", "grpG"} {
					count := 0
					for _, c := range nodes {
						if !c.isPartitioned() && c.leaseHeld() && !c.isRemoteTopic(topic) {
							count++
						}
					}
					if count > 1 {
						t.Fatalf("two owners %v %v %v", a, b, d)
					}
				}
			}
		}
	}
}

func TestMisplacedBuildStaysAlive(t *testing.T) {
	c, _ := testCluster(t)
	t.Setenv("ONCEWIRE_ROLLING_FLOOR", "3")
	if err := c.configureProtocol(); err != nil {
		t.Fatal("incompatible image would restart", err)
	}
	if wire, _ := c.release.negotiate(c.release); wire != 0 {
		t.Fatal("invalid window joined")
	}
}
