package main

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"reflect"
	"testing"
)

type wireOp int
type wireS struct{ V int }
type wireOld struct {
	Kind wireOp
	A    *int
	B    *wireS
	C    map[string]any
}
type wireNew struct {
	Kind  wireOp
	A     *int
	B     *wireS
	C     map[string]any
	Extra int
}

func wireRoundTrip(a, b any) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(a); err != nil {
		return err
	}
	return gob.NewDecoder(&buf).Decode(b)
}
func TestGobCompatibility(t *testing.T) {
	if os.Getenv("WIRE_RULES") != "1" {
		runWireTest(t, "WIRE_RULES", "TestGobCompatibility")
		return
	}
	z := 0
	var a wireOld
	if err := wireRoundTrip(wireNew{Kind: 99, A: &z, B: &wireS{}, Extra: 9}, &a); err != nil || a.A != nil || a.B == nil || a.Kind != 99 {
		t.Fatalf("%#v %v", a, err)
	}
	t.Logf("unknown enum=%d pointer-to-zero=%v empty-struct-pointer=%v unknown field discarded", a.Kind, a.A, a.B)
	var b wireNew
	if err := wireRoundTrip(wireOld{Kind: 2}, &b); err != nil || b.Extra != 0 {
		t.Fatal(err)
	}
	b.Extra = 7
	if err := wireRoundTrip(wireNew{Kind: 1}, &b); err != nil || b.Extra != 7 {
		t.Fatal(err)
	}
	t.Log("missing value zero on fresh, retained on reused")
	var p struct{ A int }
	n := 11
	if err := wireRoundTrip(wireOld{A: &n}, &p); err != nil || p.A != n {
		t.Fatal(err)
	}
	if err := wireRoundTrip(wireOld{Kind: 3}, &struct{ Kind uint }{}); err == nil {
		t.Fatal("integer sign change")
	} else {
		t.Log("pointer flattened, signedness change fails", err)
	}
	if err := wireRoundTrip([]*wireS{nil}, new([]*wireS)); err == nil {
		t.Fatal("nil element")
	} else {
		t.Log(err)
	}
	if err := wireRoundTrip(wireOld{C: map[string]any{"a": nil, "b": int(3)}}, &a); err != nil || a.C["b"].(int) != 3 {
		t.Fatal(err)
	}
	if err := wireRoundTrip(wireOld{C: map[string]any{"nested": map[string]any{"x": 1}}}, &a); err == nil {
		t.Fatal("unregistered nested type")
	} else {
		t.Log("plain map with builtin values ok, nested", err)
	}
	gob.Register(map[string]any{})
	if err := wireRoundTrip(wireOld{C: map[string]any{"nested": map[string]any{"x": 1}}}, &a); err != nil {
		t.Fatal(err)
	}
	if err := wireRoundTrip(wireOld{C: map[string]any{"x": (*wireS)(nil)}}, &a); err == nil {
		t.Fatal("typed nil")
	} else {
		t.Log(err)
	}
}

type wireNovel struct{ ID int }

func TestUnregisteredReader(t *testing.T) {
	if os.Getenv("WIRE_UNREGISTERED") == "1" {
		err := gob.NewDecoder(os.Stdin).Decode(new(wireOld))
		if err == nil {
			t.Fatal("fresh reader accepted unregistered")
		}
		fmt.Println(err)
		return
	}
	gob.Register(wireNovel{})
	var data bytes.Buffer
	if err := gob.NewEncoder(&data).Encode(wireOld{C: map[string]any{"x": wireNovel{42}}}); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestUnregisteredReader", "-test.v")
	cmd.Env = append(os.Environ(), "WIRE_UNREGISTERED=1")
	cmd.Stdin = &data
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatal(err)
	}
	t.Log(string(out))
}

// Use fresh processes because gob assigns type numbers globally and keeps a
// global registry of interface types. Every encoded map has one key.
func runWireTest(t *testing.T, flag, test string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$")
	cmd.Env = append(os.Environ(), flag+"=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("先提协议版本，再审核线格式和降级路径: %v %s", err, out)
	}
}

func bridgeSamples() []any {
	srv := &ServerComMessage{Data: &MsgServerData{SeqId: 37, Content: []any{map[string]any{"i": 1}, MsgAccessMode{Mode: "JRW"}, map[string]int{"k": 1}, map[string]string{"k": "v"}, json.RawMessage("[]"), []MsgRange{{LowId: 1, HiId: 3}}}}}
	return []any{
		ClusterHello{"a", "b", 33, 4, clusterRelease{1, 1, 1, "bridge"}},
		ClusterPing{Signature: "sig", Generation: 4, Node: "a", Fingerprint: 33},
		ClusterReq{Generation: 4, Fingerprint: 33, Node: "a", ReqType: ProxyReqBroadcast, Sess: &ClusterSess{Sid: "s", Uid: 14}, CliMsg: &ClientComMessage{Pub: &MsgClientPub{Content: "sample", Head: map[string]any{"x": 1}}}},
		ClusterReq{Generation: 4, ReqType: ProxyReqLeave, Gone: true},
		ClusterRoute{Node: "a", Signature: "sig", SrvMsg: srv},
		ClusterResp{Node: "a", Generation: 4, ReqGeneration: 8, SrvMsg: srv},
		ClusterResp{Node: "a", Generation: 4, ReqGeneration: 8, Batch: []*ServerComMessage{srv, srv}, More: true},
		ClusterResp{Node: "a", Generation: 4, ReqGeneration: 8, Reset: true, ResetChan: true},
		UserCacheReq{Node: "a", UserId: 2, Unread: 1, Inc: true},
		ClusterHealth{Leader: "a", Term: 1, Signature: "sig", Nodes: []string{"a", "b"}},
		ClusterVoteRequest{Node: "a", Term: 9}, ClusterVoteResponse{Result: true, Term: 9},
		"grpX", ClusterUserGone{Topic: "grpX", Final: true, Instance: "i", User: "u"}, true,
	}
}

func checkWireSample(t *testing.T, path string, items []any) {
	t.Helper()
	var encoded bytes.Buffer
	enc := gob.NewEncoder(&encoded)
	for _, v := range items {
		if err := enc.Encode(v); err != nil {
			t.Fatal(err)
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, encoded.Bytes()) {
		t.Error("先提协议版本，保留旧版样本")
	}
	dec := gob.NewDecoder(bytes.NewReader(before))
	for _, v := range items {
		dest := reflect.New(reflect.TypeOf(v))
		if err := dec.Decode(dest.Interface()); err != nil || !reflect.DeepEqual(v, dest.Elem().Interface()) {
			t.Fatalf("先提协议版本: %T %v", v, err)
		}
	}
	if err := dec.Decode(nil); err != io.EOF {
		t.Error("incomplete fixture coverage")
	}
}

func TestGoldenCluster(t *testing.T) {
	if os.Getenv("WIRE_GOLDEN") != "1" {
		runWireTest(t, "WIRE_GOLDEN", "TestGoldenCluster")
		return
	}
	registerGobTypes()
	checkWireSample(t, "testdata/cluster-v1.gob", bridgeSamples())
	checkWireSample(t, "testdata/cluster-v2.gob", []any{ClusterPingV2{"sig", 4, "a", 33, 120}})
}
