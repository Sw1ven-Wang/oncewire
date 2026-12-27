package main

import (
	"context"
	"errors"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gomodule/redigo/redis"
	"github.com/tinode/chat/server/store/types"
)

const (
	ratePoolSize      = 16
	rateTimeout       = 50 * time.Millisecond
	rateFailureWindow = 200 * time.Millisecond
	rateCooldown      = 500 * time.Millisecond
	rateKey           = "oncewire:pub:v1:"
)

// As in pubLimiter, keep the instant the bucket will be full. Use exact
// integer microseconds throughout, including when writing Lua numbers to Redis.
// A clock rollback must neither mint tokens nor lock an account indefinitely.
var takeScript = redis.NewScript(1, `
local clock = redis.call('TIME')
local now = clock[1]*1000000 + clock[2]
local step, span = tonumber(ARGV[1]), tonumber(ARGV[2])
local value = redis.call('GET', KEYS[1])
local full = now
if value then
    if #value > 16 or not string.match(value, '^%d+$') then
        return redis.error_reply('invalid bucket')
    end
    full = tonumber(value)
    if full > 9007199254740991 then return redis.error_reply('invalid bucket') end
end
local rollback = full > now + span
full = math.min(math.max(full, now), now + span)
local wait = full - now - (span - step)
if wait <= 0 or rollback then
    if wait <= 0 then full = full + step end
    redis.call('SET', KEYS[1], string.format('%.0f', full), 'PX', math.ceil(span/1000)+1)
end
return {now, math.max(wait, 0)}
`)

type redisLimiter struct {
	step, span int64
	dial       func(context.Context) (redis.Conn, error)
	// Bound waiting separately so timeouts here do not trip the circuit.
	slots chan struct{}

	mu           sync.Mutex
	pool         *redis.Pool
	failures     int
	firstFailure time.Time
	next         time.Time
	probing      bool
}

func newRedisLimiter(rate float64, burst int) (*redisLimiter, error) {
	addr := os.Getenv("ONCEWIRE_RATE_REDIS_ADDR")
	host, port, err := net.SplitHostPort(addr)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || portErr != nil || n == 0 || strings.ContainsAny(addr, "@/ \t\r\n") {
		return nil, errors.New("ONCEWIRE_RATE_REDIS_ADDR must be host:port without credentials")
	}
	// Round up by less than one microsecond. Reserve space for the Unix
	// timestamp in Lua's 53-bit integer precision and for time.Duration in Go.
	step := math.Ceil(1e6 / rate)
	if rate > 1e6 || step < 1 || step*float64(burst) > 1<<51 || math.IsNaN(step) {
		return nil, errors.New("unsupported rate or burst for Redis microsecond precision")
	}
	password := redis.DialPassword(os.Getenv("ONCEWIRE_RATE_REDIS_PASSWORD"))
	l := &redisLimiter{step: int64(step), span: int64(step) * int64(burst), slots: make(chan struct{}, ratePoolSize)}
	l.dial = func(ctx context.Context) (redis.Conn, error) {
		return redis.DialContext(ctx, "tcp", addr, password,
			redis.DialReadTimeout(rateTimeout), redis.DialWriteTimeout(rateTimeout))
	}
	l.pool = l.newPool()
	return l, nil
}

func (l *redisLimiter) newPool() *redis.Pool {
	return &redis.Pool{DialContext: l.dial, MaxIdle: ratePoolSize, MaxActive: ratePoolSize}
}

func (l *redisLimiter) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pool.Close()
}

// The pool identifies a generation. Only one new publish can probe a failed
// service. Completions from the previous generation cannot change its state.
func (l *redisLimiter) begin(now time.Time) *redis.Pool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.probing || now.Before(l.next) {
		return nil
	}
	l.probing = !l.next.IsZero()
	return l.pool
}

func (l *redisLimiter) finish(pool *redis.Pool, result rateFailure, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pool != pool {
		return
	}
	probe := l.probing
	l.probing = false
	if result == ratePoolWait {
		return
	}
	if result == rateOK {
		l.failures = 0
		l.firstFailure = time.Time{}
		l.next = time.Time{}
		return
	}
	// Concurrent timeouts can all come from a single short pause. Require
	// sustained failures before opening, but back off immediately on a failed probe.
	if l.failures == 0 {
		l.firstFailure = now
	}
	l.failures++
	if probe || (l.failures >= 3 && now.Sub(l.firstFailure) >= rateFailureWindow) {
		l.next = now.Add(rateCooldown)
		l.pool = l.newPool()
		// Close idle sockets and retire checked-out ones on return. Do not
		// abort a command which may still get a valid answer.
		pool.Close()
	}
}

func (l *redisLimiter) take(uid types.Uid) (wait time.Duration, at int64, failure rateFailure) {
	pool := l.begin(time.Now())
	if pool == nil {
		return 0, 0, rateCircuit
	}
	defer func() { l.finish(pool, failure, time.Now()) }()
	ctx, cancel := context.WithTimeout(context.Background(), rateTimeout)
	defer cancel()
	select {
	case l.slots <- struct{}{}:
		defer func() { <-l.slots }()
	case <-ctx.Done():
		return 0, 0, ratePoolWait
	}
	if ctx.Err() != nil {
		return 0, 0, ratePoolWait
	}
	start := time.Now()
	conn, err := pool.GetContext(ctx)
	var answer []any
	if err == nil {
		defer conn.Close()
		// Redigo retries EVALSHA only for an explicit NOSCRIPT reply. Never
		// repeat the debit after a timeout or a lost response.
		answer, err = redis.Values(takeScript.DoContext(ctx, conn, rateKey+uid.String(), l.step, l.span))
	}
	metrics.rateRedisSeconds.Observe(time.Since(start).Seconds())
	if err != nil || len(answer) != 2 {
		var timeout net.Error
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout()) {
			return 0, 0, rateTimedOut
		}
		return 0, 0, rateBackend
	}
	at, validTime := answer[0].(int64)
	delay, validDelay := answer[1].(int64)
	if !validTime || !validDelay || at <= 0 || delay < 0 || delay > l.step {
		return 0, 0, rateBackend
	}
	return time.Duration(delay) * time.Microsecond, at, rateOK
}
