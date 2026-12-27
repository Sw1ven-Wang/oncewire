package main

import (
	"errors"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/publishstats"
	"github.com/tinode/chat/server/store/types"
)

// limitsConfig protects a node from too much work. A missing value means the
// default, zero disables the limit.
type limitsConfig struct {
	// Per account, on this node or shared across nodes in Redis mode.
	UserMsgRate  *float64 `json:"user_msg_rate"`
	UserMsgBurst *int     `json:"user_msg_burst"`
	// The node starts to refuse work when more messages are being written to the
	// database at the same time, or when writing takes longer on average.
	MaxInflightSaves  *int `json:"max_inflight_saves"`
	SaveLatencyHighMs *int `json:"save_latency_high_ms"`
}

const (
	defaultUserMsgRate  = 10
	defaultUserMsgBurst = 30
	// See deploy/README.md for the measurements.
	defaultMaxInflightSaves  = 24
	defaultSaveLatencyHighMs = 500
)

func valueOr[T any](value *T, missing T) T {
	if value == nil {
		return missing
	}
	return *value
}

func limitsInit(config *limitsConfig) error {
	if config == nil {
		config = &limitsConfig{}
	}
	rate, burst := valueOr(config.UserMsgRate, defaultUserMsgRate), valueOr(config.UserMsgBurst, defaultUserMsgBurst)
	inflight, latency := valueOr(config.MaxInflightSaves, defaultMaxInflightSaves), valueOr(config.SaveLatencyHighMs, defaultSaveLatencyHighMs)
	if rate < 0 || burst < 0 || inflight < 0 || latency < 0 {
		return errors.New("limits must not be negative")
	}
	mode := os.Getenv("ONCEWIRE_RATE_MODE")
	if mode == "" {
		mode = "local"
	}
	if mode != "local" && mode != "redis" {
		return errors.New("ONCEWIRE_RATE_MODE must be local or redis")
	}
	var local *pubLimiter
	var shared *redisLimiter
	if rate > 0 && burst > 0 {
		if mode == "redis" {
			var err error
			if shared, err = newRedisLimiter(rate, burst); err != nil {
				return err
			}
		} else {
			local = newPubLimiter(rate, burst)
		}
	}
	globals.pubLimit, globals.pubRedis = local, shared
	metrics.rate.Set(rate)
	metrics.burst.Set(float64(burst))
	metrics.rateRedis.Set(0)
	if mode == "redis" {
		metrics.rateRedis.Set(1)
	}
	globals.overload = newOverloadGuard(inflight, time.Duration(latency)*time.Millisecond)
	go globals.pubLimit.run()
	go globals.overload.run()
	logs.Info.Printf("limits: mode=%s user_msg_rate=%v user_msg_burst=%d max_inflight_saves=%d save_latency_high_ms=%d",
		mode, rate, burst, inflight, latency)
	return nil
}

// Check the authenticated sender (including root acting on another user's
// behalf) once at the entrance, before forwarding or taking any queue space.
func (msg *ClientComMessage) admitAccount() bool {
	uid := types.ParseUserId(msg.AsUser)
	var wait time.Duration
	if l := globals.pubRedis; l != nil {
		var at int64
		var failure rateFailure
		wait, at, failure = l.take(uid)
		if failure != rateOK {
			metrics.rateFailures[failure].Inc()
			reply := ErrServiceUnavailableReply(msg, types.TimeNow())
			reply.Ctrl.Params = retryParams("rate_unavailable", time.Duration(1000+rand.IntN(2001))*time.Millisecond)
			msg.replyWithCause(reply, publishstats.RateUnavailable)
			return false
		}
		msg.Origin.trace("rate", "redis_us", at, "wait_us", wait.Microseconds())
	} else {
		wait = globals.pubLimit.take(uid, time.Now())
	}
	if wait > 0 {
		metrics.throttled[throttledRate].Inc()
		msg.reply(ErrTooManyRequestsReply(msg, types.TimeNow(), wait))
		return false
	}
	metrics.rateAdmitted.Inc()
	return true
}

const (
	pubLimitShards = 16
	// About 10 MB in total. Only accounts which have published in the last
	// burst/rate seconds take space.
	pubLimitShardUsers = 8192
	pubLimitSweep      = time.Minute
	pubLimitSweepFull  = time.Second
)

// pubLimiter is a token bucket for every account. Instead of tokens it keeps the
// time when the bucket will be full again: a full bucket needs no record at all.
type pubLimiter struct {
	// Time to get one token, and all but one of them.
	token, spare time.Duration
	shards       [pubLimitShards]pubLimitShard
}

type pubLimitShard struct {
	lock  sync.Mutex
	full  map[types.Uid]time.Time
	swept time.Time
}

func newPubLimiter(rate float64, burst int) *pubLimiter {
	if rate <= 0 || burst <= 0 {
		return nil
	}
	l := &pubLimiter{token: time.Duration(float64(time.Second) / rate)}
	l.spare = time.Duration(burst-1) * l.token
	for i := range l.shards {
		l.shards[i].full = make(map[types.Uid]time.Time)
	}
	return l
}

// take allows a message and returns 0, or tells how long to wait.
func (l *pubLimiter) take(uid types.Uid, now time.Time) time.Duration {
	if l == nil {
		return 0
	}
	shard := &l.shards[uint64(uid)%pubLimitShards]
	shard.lock.Lock()
	defer shard.lock.Unlock()

	full, known := shard.full[uid]
	if !known && len(shard.full) >= pubLimitShardUsers {
		if now.Sub(shard.swept) >= pubLimitSweepFull {
			shard.sweep(now)
		}
		if len(shard.full) >= pubLimitShardUsers {
			// Do not make newcomers pay. The overload protection still applies.
			return 0
		}
	}
	if full.Before(now) {
		full = now
	}
	if wait := full.Sub(now) - l.spare; wait > 0 {
		return wait
	}
	shard.full[uid] = full.Add(l.token)
	return 0
}

func (s *pubLimitShard) sweep(now time.Time) {
	s.swept = now
	for uid, full := range s.full {
		if !full.After(now) {
			delete(s.full, uid)
		}
	}
}

func (l *pubLimiter) sweep(now time.Time) {
	for i := range l.shards {
		shard := &l.shards[i]
		shard.lock.Lock()
		shard.sweep(now)
		shard.lock.Unlock()
	}
}

func (l *pubLimiter) run() {
	if l == nil {
		return
	}
	for now := range time.Tick(pubLimitSweep) {
		l.sweep(now)
	}
}

const (
	overloadTick = 500 * time.Millisecond
	// The latency is averaged over this many ticks.
	overloadWindow = 6
	// Fewer messages say nothing about the database.
	overloadSamples = 5
	// Consecutive bad ticks before anything is refused: one may be a coincidence.
	overloadPatience = 2
	// Change of the level per tick, in 1/1000. Recovery is slower, so that the work which
	// was held back does not cause the next overload.
	overloadRise int32 = 100
	overloadFall int32 = 50
	// The same when the signals are below their limits but not by far. Without it a node
	// which has become a bit slower for good would refuse work forever.
	overloadDrift int32 = 10
	// Below this level only bulk reads are refused.
	overloadPubLevel = 0.3
	// Always let some messages through: they show when the database recovers.
	overloadPubShare = 0.9
	// A page of history of this size is a bulk read. Smaller ones close gaps
	// after a reconnect.
	overloadBulkCount = 100
)

// overloadGuard refuses a part of new work while the database is too slow. The
// part grows while a signal is over its limit. It shrinks otherwise: fast when all
// signals are below a half of the limit, slowly in between.
type overloadGuard struct {
	maxInflight int
	maxLatency  time.Duration

	lock sync.Mutex
	// Concurrent transactions and the sum of their start times. Message
	// counts only decide if there are enough samples to use the latency.
	inflight int
	messages int
	started  time.Duration
	// Finished ones, by tick.
	ticks [overloadWindow]struct {
		count    int
		messages int
		total    time.Duration
	}
	tick, bad int

	epoch time.Time
	// From 0 to 1, in 1/1000.
	level atomic.Int32
	// Replaced in tests.
	random func() float64
}

func newOverloadGuard(maxInflight int, maxLatency time.Duration) *overloadGuard {
	if maxInflight <= 0 && maxLatency <= 0 {
		return nil
	}
	return &overloadGuard{maxInflight: maxInflight, maxLatency: maxLatency, epoch: time.Now(), random: rand.Float64}
}

// begin and end enclose writing of one message. It's never interrupted.
func (g *overloadGuard) begin(now time.Time) {
	g.beginBatch(now, 1)
}

func (g *overloadGuard) beginBatch(now time.Time, messages int) {
	if g == nil {
		return
	}
	g.lock.Lock()
	g.inflight++
	g.messages += messages
	g.started += now.Sub(g.epoch)
	g.lock.Unlock()
}

func (g *overloadGuard) end(start, now time.Time) {
	g.endBatch(start, now, 1)
}

func (g *overloadGuard) endBatch(start, now time.Time, messages int) {
	if g == nil {
		return
	}
	g.lock.Lock()
	g.inflight--
	g.messages -= messages
	g.started -= start.Sub(g.epoch)
	g.ticks[g.tick].count++
	g.ticks[g.tick].messages += messages
	g.ticks[g.tick].total += now.Sub(start)
	g.lock.Unlock()
}

// step updates the level once per tick.
func (g *overloadGuard) step(now time.Time) {
	g.lock.Lock()
	inflight := g.inflight
	messages := g.messages
	// The time spent on unfinished messages counts too: if the database does not
	// respond at all, there are no others.
	count, total := inflight, time.Duration(inflight)*now.Sub(g.epoch)-g.started
	for _, t := range g.ticks {
		count += t.count
		messages += t.messages
		total += t.total
	}
	g.tick = (g.tick + 1) % overloadWindow
	g.ticks[g.tick].count, g.ticks[g.tick].total = 0, 0
	g.ticks[g.tick].messages = 0
	g.lock.Unlock()

	var latency time.Duration
	if messages >= overloadSamples && count > 0 {
		latency = total / time.Duration(count)
	}
	over := g.maxInflight > 0 && inflight > g.maxInflight || g.maxLatency > 0 && latency > g.maxLatency
	calm := (g.maxInflight <= 0 || inflight <= g.maxInflight/2) && (g.maxLatency <= 0 || latency <= g.maxLatency/2)

	before := g.level.Load()
	level := before
	if over {
		if g.bad++; g.bad >= overloadPatience {
			level = min(1000, level+overloadRise)
		}
	} else {
		g.bad = 0
		fall := overloadDrift
		if calm {
			fall = overloadFall
		}
		if level -= fall; level < 0 {
			level = 0
		}
	}
	g.level.Store(level)
	if before == 0 && level > 0 {
		logs.Warn.Printf("overload: refusing new work, %d saves in flight, %v on average", inflight, latency)
	} else if before > 0 && level == 0 {
		logs.Info.Println("overload: over")
	}
}

func (g *overloadGuard) run() {
	if g == nil {
		return
	}
	for now := range time.Tick(overloadTick) {
		g.step(now)
	}
}

// admitBulk decides about a search or a large page of history: these go first.
// It returns 0 or the time to wait before trying again.
func (g *overloadGuard) admitBulk() time.Duration {
	if g == nil {
		return 0
	}
	return g.admit(float64(g.level.Load()) / 1000 / overloadPubLevel)
}

// admitPub decides about a new message.
func (g *overloadGuard) admitPub() time.Duration {
	if g == nil {
		return 0
	}
	level := float64(g.level.Load()) / 1000
	return g.admit((level - overloadPubLevel) / (1 - overloadPubLevel) * overloadPubShare)
}

func (g *overloadGuard) admit(refused float64) time.Duration {
	if refused <= 0 || g.random() >= refused {
		return 0
	}
	// From 1 to 6 seconds. Clients must not come back all at once.
	base := time.Second + time.Duration(g.level.Load())*2*time.Millisecond
	return base + time.Duration(g.random()*float64(base))
}

// isBulkRead tells a large page of history from a small gap.
func isBulkRead(req *MsgGetOpts) bool {
	if req == nil {
		return true
	}
	count := req.Limit
	if count <= 0 {
		count = overloadBulkCount
	}
	if req.BeforeId > 0 {
		count = min(count, req.BeforeId-req.SinceId)
	}
	if len(req.IdRanges) > 0 {
		ids := 0
		for _, r := range req.IdRanges {
			ids += max(1, r.HiId-r.LowId)
		}
		count = min(count, ids)
	}
	return count >= overloadBulkCount
}
