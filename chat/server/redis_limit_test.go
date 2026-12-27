package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gomodule/redigo/redis"
	"github.com/tinode/chat/server/auth"
	"github.com/tinode/chat/server/store/types"
)

// A typo must never silently switch a cluster back to per-node limits.
func TestRateMode(t *testing.T) {
	limited(t, nil, nil)
	zero := 0
	conf := &limitsConfig{MaxInflightSaves: &zero, SaveLatencyHighMs: &zero}
	t.Setenv("ONCEWIRE_RATE_MODE", "redis")
	t.Setenv("ONCEWIRE_RATE_REDIS_ADDR", "")
	if err := limitsInit(conf); err == nil {
		t.Fatal("strict limiter without an address was accepted")
	}
	t.Setenv("ONCEWIRE_RATE_REDIS_ADDR", "user:secret@host:6379")
	if err := limitsInit(conf); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("accepted credentials in the address or included them in an error")
	}
	off := 0.0
	conf.UserMsgRate = &off
	if err := limitsInit(conf); err != nil || globals.pubRedis != nil || globals.pubLimit != nil {
		t.Fatal("rate zero must not require a Redis connection")
	}
	t.Setenv("ONCEWIRE_RATE_MODE", "other")
	if err := limitsInit(conf); err == nil {
		t.Fatal("unknown rate mode was accepted")
	}
}

func TestRateServiceDown(t *testing.T) {
	synctest.Test(t, checkRateServiceDown)
}

func checkRateServiceDown(t *testing.T) {
	limited(t, nil, nil)
	t.Setenv("ONCEWIRE_RATE_MODE", "redis")
	t.Setenv("ONCEWIRE_RATE_REDIS_ADDR", "127.0.0.1:6597")
	zero := 0
	if err := limitsInit(&limitsConfig{MaxInflightSaves: &zero, SaveLatencyHighMs: &zero}); err != nil {
		t.Fatal(err)
	}
	// Keep the default suite independent of what is running on the host.
	dials := 0
	globals.pubRedis.pool.DialContext = func(context.Context) (redis.Conn, error) {
		dials++
		return nil, syscall.ECONNREFUSED
	}
	s := test_makeSession(1)
	queue := make(chan *ClientComMessage, 1)
	s.subs = map[string]*Subscription{"grpTest": {broadcast: queue}}
	for i := range 8 {
		if i == 5 {
			<-time.After(200 * time.Millisecond) // advance the virtual clock
		}
		s.dispatchRaw([]byte(`{"pub":{"id":"1","topic":"grpTest","content":"hello"}}`))
		select {
		case <-queue:
			t.Fatal("published without checking quota")
		case reply := <-s.send:
			wait := retryAfter(t, reply.(*ServerComMessage).Ctrl, 503, "rate_unavailable")
			if wait < 1000 || wait > 3000 {
				t.Fatalf("unexpected backoff %d", wait)
			}
		case <-time.After(time.Second):
			t.Fatal("no reply")
		}
		if globals.pubRedis.next.IsZero() != (i < 5) || dials != min(i+1, 6) || len(queue) != 0 {
			t.Fatal("refused connections must fail closed before and during the cooldown", i, dials, len(queue))
		}
	}
}

func testRateLimiter(t *testing.T) *redisLimiter {
	t.Helper()
	t.Setenv("ONCEWIRE_RATE_REDIS_ADDR", "127.0.0.1:6597")
	l, err := newRedisLimiter(10, 30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.close)
	return l
}

func TestRatePoolWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := testRateLimiter(t)
		now := time.Now()
		pool := l.begin(now)
		l.finish(pool, rateBackend, now.Add(-time.Second))
		l.finish(pool, rateTimedOut, now)
		for range 16 {
			l.slots <- struct{}{}
		}
		// All slots are busy. Queued publishers must neither extend the
		// backend failure streak nor block a completed successful request.
		var wg sync.WaitGroup
		for range 64 {
			wg.Go(func() {
				_, _, fail := l.take(1)
				if fail != ratePoolWait || time.Since(now) != 50*time.Millisecond {
					t.Errorf("pool wait = %v after %v", fail, time.Since(now))
				}
			})
		}
		synctest.Wait()
		if l.failures != 2 || l.begin(now) == nil {
			t.Fatal("two backend failures must not open the circuit")
		}
		l.finish(pool, rateOK, now)
		wg.Wait()
		if l.failures != 0 || l.begin(time.Now()) != pool {
			t.Fatal("pool waits interfered with success")
		}
		t.Logf("64 pool waits, 16 occupied slots, virtual deadline %v", time.Since(now))
	})
}

func TestRateCircuit(t *testing.T) {
	l := testRateLimiter(t)
	now := time.Unix(1, 0)
	initial := l.begin(now)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() { l.finish(initial, rateTimedOut, now) })
	}
	wg.Wait()
	if l.begin(now) != initial {
		t.Fatal("one concurrent timeout burst opened the circuit")
	}
	const window = 200 * time.Millisecond
	l.finish(initial, rateBackend, now.Add(window-1))
	l.finish(initial, rateOK, now.Add(window-1))
	now = now.Add(window)
	l.finish(initial, rateBackend, now)
	l.finish(initial, rateTimedOut, now)
	l.finish(initial, rateBackend, now.Add(window-1))
	if l.begin(now.Add(window-1)) != initial {
		t.Fatal("success did not restart the failure window")
	}
	now = now.Add(window)
	l.finish(initial, ratePoolWait, now)
	if l.failures != 3 || l.begin(now) != initial {
		t.Fatal("waiting for a slot must not affect the failure window")
	}
	l.finish(initial, rateBackend, now)
	if l.begin(now.Add(rateCooldown-1)) != nil {
		t.Fatal("no cooldown")
	}
	now = now.Add(rateCooldown)
	probe := l.begin(now)
	l.finish(initial, rateOK, now)
	if probe == nil || probe == initial || l.begin(now) != nil {
		t.Fatal("expected just one probe on a fresh pool")
	}
	l.finish(probe, rateBackend, now)
	if l.begin(now.Add(rateCooldown-1)) != nil {
		t.Fatal("failed probe reopened traffic")
	}
	now = now.Add(rateCooldown)
	l.finish(l.begin(now), rateOK, now)
	if l.begin(now) == nil || l.begin(now) == nil || l.failures != 0 {
		t.Fatal("successful probe did not restore all traffic")
	}
}

// Use only an isolated, disposable Redis. The response-loss test interposes
// on the TCP connection to Redis, with no password or other clients involved.
func redisForTest(t *testing.T) (*redisLimiter, redis.Conn, types.Uid) {
	t.Helper()
	addr := os.Getenv("ONCEWIRE_TEST_REDIS")
	if addr == "" {
		t.Skip("set ONCEWIRE_TEST_REDIS for an isolated Redis")
	}
	t.Setenv("ONCEWIRE_RATE_REDIS_ADDR", addr)
	t.Setenv("ONCEWIRE_RATE_REDIS_PASSWORD", "")
	c, err := redis.Dial("tcp", addr, redis.DialReadTimeout(time.Second), redis.DialWriteTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	l, err := newRedisLimiter(10, 30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.close)
	return l, c, types.Uid(rand.Uint64())
}

func TestRedisRollback(t *testing.T) {
	l, c, uid := redisForTest(t)
	key := rateKey + uid.String()
	clock, err := redis.Int64s(c.Do("TIME"))
	if err != nil || len(clock) != 2 {
		t.Fatal("Redis clock unavailable", err)
	}
	if _, err := c.Do("SET", key, (clock[0]+3600)*1000000+clock[1], "PX", 3600000); err != nil {
		t.Fatal(err)
	}
	wait, at, fail := l.take(uid)
	full, err := redis.Int64(c.Do("GET", key))
	ttl, _ := redis.Int(c.Do("PTTL", key))
	if err != nil || fail != rateOK || wait != 100*time.Millisecond || full != at+3000000 || ttl <= 0 || ttl > 3001 {
		t.Fatal("not clamped to an empty bucket", err, wait, at, fail, full, ttl)
	}
	time.Sleep(155 * time.Millisecond)
	w, now, fail := l.take(uid)
	if fail != rateOK || w != 0 {
		t.Fatal("no recovery", w, fail)
	}
	full, err = redis.Int64(c.Do("GET", key))
	expected := at + 3000000
	if now > expected {
		expected = now
	}
	if err != nil || full != expected+100000 {
		t.Fatal("lost fractional refill", err, full)
	}
	t.Logf("clock rollback: retry=%v TTL=%dms next accepted after %d us", wait, ttl, now-at)
}

func TestRedisInvalidState(t *testing.T) {
	l, c, uid := redisForTest(t)
	for _, bad := range []string{"", "-1", "1.5", "1e6", "9007199254740992", "x"} {
		if _, err := c.Do("SET", rateKey+uid.String(), bad, "PX", 3000); err != nil {
			t.Fatal(err)
		}
		if _, _, fail := l.take(uid); fail != rateBackend {
			t.Fatal("invalid bucket accepted", bad, fail)
		}
		if _, _, fail := l.take(uid + 1); fail != rateOK {
			t.Fatal("isolated error blocked another account")
		}
	}
}

func TestRedisSender(t *testing.T) {
	l, c, uid := redisForTest(t)
	limited(t, nil, nil)
	globals.pubRedis = l
	s := test_makeSession(uid + 1)
	s.authLvl = auth.LevelRoot
	q := make(chan *ClientComMessage, 1)
	s.subs = map[string]*Subscription{"grpTest": {broadcast: q}}
	s.dispatchRaw([]byte(`{"pub":{"id":"1","topic":"grpTest","content":"test"},"extra":{"obo":"` + uid.UserId() + `"}}`))
	a, _ := redis.Bool(c.Do("EXISTS", rateKey+uid.String()))
	b, _ := redis.Bool(c.Do("EXISTS", rateKey+s.uid.String()))
	if len(q) != 1 || !a || b {
		t.Fatal("charged wrong account", len(q), a, b)
	}
}

// Read the actual script reply, then close the connection without passing
// a byte to the client. A second debit would move full another step.
type lostReply struct {
	net.Conn
	reply chan string
}

func (c lostReply) Read(b []byte) (int, error) {
	var data strings.Builder
	for strings.Count(data.String(), "\r\n") < 3 {
		n, err := c.Conn.Read(b)
		if err != nil {
			return 0, err
		}
		data.Write(b[:n])
	}
	c.reply <- data.String()
	c.Conn.Close()
	return 0, io.EOF
}

func TestRedisLostReply(t *testing.T) {
	l, c, uid := redisForTest(t)
	if err := takeScript.Load(c); err != nil {
		t.Fatal(err)
	}
	reply := make(chan string, 2)
	l.pool.DialContext = func(ctx context.Context) (redis.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", os.Getenv("ONCEWIRE_TEST_REDIS"))
		if err != nil {
			return nil, err
		}
		return redis.NewConn(lostReply{raw, reply}, rateTimeout, rateTimeout), nil
	}
	if _, _, fail := l.take(uid); fail != rateBackend || len(reply) != 1 {
		t.Fatal("expected one lost reply", fail, len(reply))
	}
	var at int64
	if _, err := fmt.Sscanf(<-reply, "*2\r\n:%d\r\n:0\r\n", &at); err != nil {
		t.Fatal(err)
	}
	full, err := redis.Int64(c.Do("GET", rateKey+uid.String()))
	if err != nil || full-at != l.step {
		t.Fatal("wrong debit", full-at, err)
	}
	t.Logf("lost reply: decision=%d full=%d debit_us=%d", at, full, full-at)
}

func TestRedisInFlightSurvivesCircuit(t *testing.T) {
	l, _, _ := redisForTest(t)
	old := l.begin(time.Now())
	conn, err := old.GetContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Send("PING"); err != nil {
		t.Fatal(err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i := range 3 {
		l.finish(old, rateTimedOut, now.Add(time.Duration(i)*100*time.Millisecond))
	}
	if l.pool == old {
		t.Fatal("pool was not retired")
	}
	if pong, err := redis.String(conn.Receive()); err != nil || pong != "PONG" {
		t.Fatal("in-flight response interrupted", err)
	}
}
