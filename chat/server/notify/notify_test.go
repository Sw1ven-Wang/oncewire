package notify

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSendConcurrency(t *testing.T) {
	for _, value := range []string{"0", "-1", "65", "16.5", "bad"} {
		if _, err := sendConcurrency(value); err == nil {
			t.Errorf("accepted %q", value)
		}
	}
	for _, tc := range []struct {
		raw  string
		want int
	}{{"", defaultConcurrency}, {"1", 1}, {"17", 17}, {"64", 64}} {
		got, err := sendConcurrency(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("concurrency %q: %d, %v", tc.raw, got, err)
		}
	}
}

func TestLocalBudget(t *testing.T) {
	var b budget
	if b.take(1) {
		t.Fatal("uninitialized")
	}
	b.replace(1, 128, time.Second)
	var n atomic.Int32
	var wg sync.WaitGroup
	for range 512 {
		wg.Go(func() {
			if b.take(1) {
				n.Add(1)
			}
		})
	}
	wg.Wait()
	b.replace(1, 128, time.Second)
	if n.Load() != 128 || b.take(1) {
		t.Fatal(n.Load())
	}
	b.replace(2, 12, -1)
	if b.take(1) {
		t.Fatal("stale")
	}
	b.replace(3, 1, time.Second)
	if b.take(2) || !b.take(1) {
		t.Fatal("partial reservation")
	}
}
func TestFirstPublishFailure(t *testing.T) {
	n := 0
	rows := []event{{ID: 1}, {ID: 3}, {ID: 4}}
	sent, err := publishPrefix(rows, func(r event) error {
		n++
		if r.ID == 3 {
			return errors.New("pause")
		}
		return nil
	})
	if err == nil || n != 2 || len(sent) != 1 || sent[0] != 1 {
		t.Fatal(sent, n, err)
	}
}
func TestLongOutage(t *testing.T) {
	for i := 1; i <= 50000; i++ {
		d := retryDelay(i, 0)
		if d < time.Second || d > time.Minute || i > 10 && d < 30*time.Second {
			t.Fatal(i, d)
		}
	}
	if retryDelay(12, 5*time.Minute) < 5*time.Minute {
		t.Fatal("retry-after ignored")
	}
}
