package main

import (
	"bytes"
	"encoding/gob"
	"io"
	"strings"
	"testing"
)

// Feed an already negotiated stream. The first record introduces the gob
// types. Subsequent records can be replayed without rebuilding descriptors.
type repeatingRecords struct {
	data   []byte
	offset int
}

func (r *repeatingRecords) Read(p []byte) (int, error) {
	n := copy(p, r.data[r.offset:])
	r.offset = (r.offset + n) % len(r.data)
	return n, nil
}

func BenchmarkClusterBody(b *testing.B) {
	body := strings.Repeat("x", 200)
	for _, tc := range []struct {
		name  string
		value any
		fresh func() any
	}{
		{"Request", &ClusterReq{Generation: 3, Fingerprint: 8, Node: "a", RcptTo: "grp", Signature: "ring",
			ReqType: ProxyReqBroadcast, Sess: &ClusterSess{Uid: 14, Sid: "s"},
			CliMsg: &ClientComMessage{Pub: &MsgClientPub{Content: body, Head: map[string]any{"x-im-cmid": strings.Repeat("a", 36)}}}},
			func() any { return new(ClusterReq) }},
		{"Reply", &ClusterResp{Generation: 3, Fingerprint: 8, Node: "a", ReqGeneration: 4, RcptTo: "grp",
			SrvMsg: &ServerComMessage{Data: &MsgServerData{SeqId: 7, Content: body}}},
			func() any { return new(ClusterResp) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for _, kind := range []string{"Original", "Admitted"} {
				b.Run(kind, func(b *testing.B) {
					var buf bytes.Buffer
					enc := gob.NewEncoder(&buf)
					if err := enc.Encode(tc.value); err != nil {
						b.Fatal(err)
					}
					start := buf.Len()
					for range 64 {
						if err := enc.Encode(tc.value); err != nil {
							b.Fatal(err)
						}
					}
					stream := io.MultiReader(bytes.NewReader(buf.Bytes()[:start]), &repeatingRecords{data: buf.Bytes()[start:]})
					p := &clusterCodec{dec: gob.NewDecoder(stream), node: new(ClusterNode),
						hello: ClusterHello{Node: "a", Fingerprint: 8, Generation: 3}}
					p.node.incoming.Store(p)
					// The previous net/rpc gobServerCodec delegated directly
					// to Decoder.Decode. Only the read function differs here.
					read := p.dec.Decode
					if kind == "Admitted" {
						read = p.ReadRequestBody
					}
					if err := read(tc.fresh()); err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					for b.Loop() {
						if err := read(tc.fresh()); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
