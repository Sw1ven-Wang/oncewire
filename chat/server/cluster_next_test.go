package main

import "testing"

func TestPingProjection(t *testing.T) {
	c, _ := testCluster(t)
	c.bootSchema = 120
	n := c.nodes["b"]
	base := n.ping(7)
	old := n.pingFor(base, 1)
	fresh := n.pingFor(base, 2)
	if _, ok := old.(*ClusterPing); !ok {
		t.Fatal("old link received a new payload")
	}
	var up ClusterPingV2
	if err := wireRoundTrip(old, &up); err != nil || up.SchemaAtStart != 0 || up.Generation != 7 {
		t.Fatal("old projection", err)
	}
	if err := wireRoundTrip(fresh, &up); err != nil || up.SchemaAtStart != 120 || up.Node != "a" {
		t.Fatal("missing schema", err)
	}
	var down ClusterPing
	if err := wireRoundTrip(fresh, &down); err != nil || down != *base {
		t.Fatal("old decoder", err)
	}
	// A forwarded request must not carry a v2 field over a v1 link.
	up.SchemaAtStart = 0
	if err := wireRoundTrip(n.pingFor(base, 1), &up); err != nil || up.SchemaAtStart != 0 {
		t.Fatal("leaked field", err)
	}
}
