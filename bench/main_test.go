package main

import (
	"os"
	"os/exec"
	"regexp"
	"testing"
	"time"
)

func TestPublishFormat(t *testing.T) {
	a := publication("grp", 3, 200, false)
	b := publication("grp", 40000, 200, false)
	id := a["head"].(map[string]string)["x-im-cmid"]
	if !regexp.MustCompile("^[a-zA-Z0-9_-]{16,64}$").MatchString(id) || b["head"].(map[string]string)["x-im-cmid"] == id {
		t.Fatal("missing or reused business ID")
	}
	for _, pkt := range []map[string]any{a, b, publication("grp", 12, 200, true)} {
		if len(pkt["content"].(string)) != 200 {
			t.Fatal("body length changed with sample index")
		}
	}
	if _, ok := publication("grp", 1, 200, true)["head"]; ok {
		t.Fatal("legacy packet has a business ID")
	}
}

func TestOneDuplicateCannotMaskOneMissing(t *testing.T) {
	a, b, c := &client{index: 0}, &client{index: 1}, &client{index: 2}
	s := &sample{}
	s.expect(&room{name: "grp", members: []*client{a, b, c}})
	s.receive(a, "grp", time.Millisecond)
	s.receive(a, "grp", time.Second)
	s.receive(b, "another", time.Millisecond)
	s.receive(c, "grp", time.Millisecond)
	var result deliveryStats
	result.add(9, s)
	if result.wanted != 3 || result.repeated != 1 || result.unexpected != 1 || len(result.got) != 2 || len(result.issues) != 2 {
		t.Fatalf("delivery accounting: %+v", result)
	}
	for _, issue := range result.issues {
		if issue.Sample != 9 || issue.Receiver == 2 || issue.Copies != map[int]int{0: 2, 1: 0}[issue.Receiver] {
			t.Fatalf("wrong receipt: %+v", issue)
		}
	}
}

func TestStormQueryFailure(t *testing.T) {
	if os.Getenv("BENCH_SAMPLE_TEST") == "1" {
		statements()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestStormQueryFailure$")
	cmd.Env = append(os.Environ(), "BENCH_SAMPLE_TEST=1", "PATH="+t.TempDir())
	if err := cmd.Run(); err == nil {
		t.Fatal("an unavailable database was reported as zero statements")
	}
}
