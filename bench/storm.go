package main

import (
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// again 用令牌重新连接，订阅 me 与所在群，并从 since 起补拉。与网页重连时的请求相同。
func (c *client) again(since int) (*client, error) {
	n, err := dial(c.base)
	if err != nil {
		return nil, err
	}
	n.uid, n.token, n.group = c.uid, c.token, c.group
	n.lock.Lock()
	n.slow = c.slow
	n.lock.Unlock()
	c.lock.Lock()
	for seq, times := range c.seqs {
		n.seqs[seq] = times
	}
	c.lock.Unlock()
	err = n.must("login", map[string]any{"scheme": "token", "secret": c.token})
	if err == nil {
		err = n.must("sub", map[string]any{"topic": "me", "get": map[string]any{"what": "desc sub tags cred"}})
	}
	if err == nil {
		err = n.must("sub", map[string]any{"topic": c.group.name,
			"get": map[string]any{"what": "desc sub data del", "data": map[string]any{"since": since, "limit": 100}}})
	}
	if err != nil {
		n.ws.Close()
		return nil, err
	}
	return n, nil
}

// lacking 统计 1..last 中没有收到的与重复收到的条数；first 是第一个缺口。
func (c *client) lacking(last int) (missing, repeated, first int) {
	c.lock.Lock()
	defer c.lock.Unlock()
	first = last + 1
	for seq := last; seq > 0; seq-- {
		if c.seqs[seq] == 0 {
			missing++
			first = seq
		} else if c.seqs[seq] > 1 {
			repeated++
		}
	}
	return
}

// fetch 分页补拉缺口，直到补齐或不再有进展。
func (c *client) fetch(last int) bool {
	for {
		missing, _, first := c.lacking(last)
		if missing == 0 {
			return true
		}
		high := last
		c.lock.Lock()
		for c.seqs[high] > 0 {
			high--
		}
		c.lock.Unlock()
		if c.must("get", map[string]any{"topic": c.group.name, "what": "data",
			"data": map[string]any{"since": first, "before": high + 1, "limit": 100}}) != nil {
			return false
		}
		if left, _, _ := c.lacking(last); left == missing {
			return c.complete(last, 2*time.Second)
		}
	}
}

func (c *client) complete(last int, limit time.Duration) bool {
	for end := time.Now().Add(limit); ; time.Sleep(20 * time.Millisecond) {
		if missing, _, _ := c.lacking(last); missing == 0 {
			return true
		}
		if time.Now().After(end) {
			return false
		}
	}
}

// recoverSlow 让停止读取的连接恢复，先看原连接能否补齐，再重连补拉。
func recoverSlow(slow []*client) map[string]any {
	last := 0
	lock.Lock()
	for _, s := range samples {
		last = max(last, s.seq)
	}
	lock.Unlock()
	closed, silent, incomplete := 0, 0, 0
	for _, c := range slow {
		c.ws.NetConn().(*net.TCPConn).SetReadBuffer(4 << 20)
		c.reading.Unlock()
	}
	// 读完网络里积压的数据，直到补齐、连接断开，或连续 5 秒没有新消息。只等固定时间会把
	// “断开的信号还没读到”误判为“连接还在”。
	for _, c := range slow {
		for before, quiet := -1, time.Now(); !c.gone.Load() && time.Since(quiet) < 5*time.Second; time.Sleep(100 * time.Millisecond) {
			missing, _, _ := c.lacking(last)
			if missing == 0 {
				break
			}
			if missing != before {
				before, quiet = missing, time.Now()
			}
		}
	}
	var times []time.Duration
	for _, c := range slow {
		if missing, _, _ := c.lacking(last); missing > 0 {
			_, _, since := c.lacking(last)
			if c.gone.Load() {
				closed++
			} else {
				// 连接还在却少了消息，客户端无从得知。
				silent++
				c.ws.Close()
			}
			begin := time.Now()
			n, err := c.again(since)
			if err != nil || !n.fetch(last) {
				incomplete++
				fmt.Fprintln(os.Stderr, "慢端未恢复：", err)
			}
			times = append(times, time.Since(begin))
			if n != nil {
				defer n.ws.Close()
			}
		}
	}
	return map[string]any{"clients": len(slow), "messages": last, "closed_by_server": closed, "silently_missing": silent,
		"incomplete_after_recovery": incomplete, "recovery_ms": summary(times)}
}

// statements 返回数据库累计语句数。
func statements() int {
	raw, err := exec.Command("docker", "exec", *db, "bash", "-c",
		`MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -N -e "show global status like 'Questions'"`).Output()
	check(err)
	fields := strings.Fields(string(raw))
	if len(fields) != 2 || fields[0] != "Questions" {
		check(fmt.Errorf("数据库语句计数缺失"))
	}
	n, err := strconv.Atoi(fields[1])
	check(err)
	return n
}

func delay(attempt int) time.Duration {
	base := 2 * float64(time.Second) * float64(int(1)<<min(attempt, 4))
	switch *backoff {
	case "none":
		return 50 * time.Millisecond
	case "old":
		return time.Duration(base * (1 + 0.3*rand.Float64()))
	}
	return time.Duration(base * (0.5 + rand.Float64()))
}

// storm：群主保持在线并持续发言，其余连接同时断开，重连后补齐缺的消息。
func storm(all []*client, rooms []*room) {
	var drop []*client
	for _, g := range rooms {
		drop = append(drop, g.members[1:]...)
	}
	say := func(g *room) (int, error) {
		r, err := g.members[0].req("pub", publication(g.name, 0, *bytes, *legacy))
		seq, _ := r.Params["seq"].(float64)
		return int(seq), err
	}
	each(len(rooms), 8, func(i int) error {
		for range 5 {
			if _, err := say(rooms[i]); err != nil {
				return err
			}
		}
		return nil
	})
	time.Sleep(3 * time.Second)

	// 每秒采样一次语句数，得到总量与峰值。
	stop, sampled := make(chan bool), make(chan bool)
	var total, peak int
	go func() {
		defer close(sampled)
		if *db == "" {
			return
		}
		first, at := statements(), time.Now()
		before := first
		for done := false; !done; {
			select {
			case <-stop:
				done = true
			case <-time.After(time.Second):
			}
			now, t := statements(), time.Now()
			if !done {
				peak = max(peak, int(float64(now-before)/t.Sub(at).Seconds()))
			}
			before, at = now, t
		}
		total = before - first
	}()
	time.Sleep(time.Second)

	var tries, failed, incomplete, repeated atomic.Int64
	var mu sync.Mutex
	var times []time.Duration
	cut := time.Now()
	for _, c := range drop {
		c.ws.Close()
	}
	var chat, back sync.WaitGroup
	last := make([]int, len(rooms))
	for i, g := range rooms {
		chat.Add(1)
		go func() {
			defer chat.Done()
			for range 5 {
				if seq, err := say(g); err == nil {
					last[i] = seq
				}
				time.Sleep(time.Second)
			}
		}()
	}
	fresh := make([]*client, len(drop))
	for i, c := range drop {
		back.Add(1)
		go func() {
			defer back.Done()
			c.lock.Lock()
			since := 1
			for c.seqs[since] > 0 {
				since++
			}
			c.lock.Unlock()
			for attempt := 0; time.Since(cut) < 2*time.Minute; attempt++ {
				time.Sleep(delay(attempt))
				tries.Add(1)
				n, err := c.again(since)
				if err != nil {
					failed.Add(1)
					continue
				}
				mu.Lock()
				times = append(times, time.Since(cut))
				mu.Unlock()
				fresh[i] = n
				return
			}
		}()
	}
	back.Wait()
	chat.Wait()
	for _, n := range fresh {
		if n == nil {
			incomplete.Add(1)
			continue
		}
		end := 0
		for j, g := range rooms {
			if g == n.group {
				end = last[j]
			}
		}
		if !n.fetch(end) {
			incomplete.Add(1)
		}
		_, r, _ := n.lacking(end)
		repeated.Add(int64(r))
	}
	close(stop)
	<-sampled
	emit(map[string]any{"label": *label, "scenario": "storm", "legacy": *legacy, "at": time.Now().Format(time.RFC3339), "backoff": *backoff,
		"users": len(all), "groups": len(rooms), "members": *size, "dropped": len(drop), "connections_tried": tries.Load(),
		"failed_tries": failed.Load(), "not_recovered_or_incomplete": incomplete.Load(), "repeated": repeated.Load(),
		"recovery_ms": summary(times), "db_statements": total, "db_statements_peak_per_s": peak, "statements_per_client": total / max(1, len(drop))})
	// 让收尾的删号用新连接。
	for i, c := range all {
		for _, n := range fresh {
			if n != nil && n.uid == c.uid {
				all[i] = n
			}
		}
	}
}
