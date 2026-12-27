// 压测客户端：同一进程内收发并计时。延迟从“计划发送时刻”算起，服务端变慢时不会漏记排队时间。
// 场景：hot=所有人在一个群；many=人数相同但分到多个小群；idle=只保持连接；
// storm=分到多个小群后同时断开，再按退避重连并补拉（见 storm.go）。
// -slow N：hot 场景中 N 个连接停止读取，采样结束后恢复并核对记录。
// -flood R：另有一个账号每秒多发 R 条，与其他人分开统计。
package main

import (
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const apiKey = "AQEAAAABAAD_rAp4DJh05a1HAwFT3A6K"

type ctrl struct {
	ID     string         `json:"id"`
	Topic  string         `json:"topic"`
	Code   int            `json:"code"`
	Text   string         `json:"text"`
	Params map[string]any `json:"params"`
}

type client struct {
	index int
	ws    *websocket.Conn
	lock  sync.Mutex
	next  int
	wait  map[string]chan ctrl
	uid   string
	group *room
	gone  atomic.Bool
	token string
	base  string
	slow  bool
	// 停止读取时持有，见 pause。
	reading sync.Mutex
	// 收到的消息编号及次数，仅 slow 与 storm 记录。
	seqs map[int]int
	last map[string]int // shared 场景逐连接、逐群检查序号
}

// room 是一个群。
type room struct {
	name    string
	members []*client
}

type sample struct {
	at         time.Duration // 相对采样开始的计划时刻
	ack        time.Duration // 0 表示没有确认
	topic      string
	targets    map[*client]receipt
	unexpected int
	// 确认码，0=超时或断线
	code  int
	flood bool
	seq   int
	identity
}

var (
	lock    sync.Mutex
	samples []*sample
	started time.Time
)

func dial(base string) (*client, error) {
	u, _ := url.Parse(base)
	u.Scheme = strings.Replace(u.Scheme, "http", "ws", 1)
	u.Path = "/v0/channels"
	u.RawQuery = "apikey=" + *key
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 20 * time.Second
	ws, _, err := dialer.Dial(u.String(), nil)
	if err != nil {
		return nil, err
	}
	c := &client{ws: ws, base: base, wait: map[string]chan ctrl{}, seqs: map[int]int{}}
	go c.read()
	return c, c.must("hi", map[string]any{"ver": "0.25", "ua": "bench/1"})
}

func (c *client) read() {
	defer c.gone.Store(true)
	for {
		c.reading.Lock()
		c.reading.Unlock()
		_, raw, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		now := time.Now()
		var msg struct {
			Ctrl *ctrl
			Data *delivery
		}
		if json.Unmarshal(raw, &msg) != nil {
			continue
		}
		if msg.Ctrl != nil {
			c.lock.Lock()
			ch := c.wait[msg.Ctrl.ID]
			delete(c.wait, msg.Ctrl.ID)
			c.lock.Unlock()
			if ch != nil {
				ch <- *msg.Ctrl
			}
		}
		if msg.Data != nil {
			c.lock.Lock()
			tracked := c.slow || *scenario == "storm"
			if tracked {
				c.seqs[msg.Data.Seq]++
			}
			c.lock.Unlock()
			if tracked {
				continue
			}
			var text string
			json.Unmarshal(msg.Data.Content, &text)
			head, _, _ := strings.Cut(text, "|")
			if study != nil {
				n, err := strconv.Atoi(head)
				digest := sha256.Sum256([]byte(text))
				lock.Lock()
				if err != nil || n < 0 || n >= len(samples) {
					study.unmatched++
				} else {
					s := samples[n]
					s.checkDelivery(c, msg.Data, digest, now.Sub(started.Add(s.at)))
				}
				lock.Unlock()
				continue
			}
			if n, err := strconv.Atoi(head); err == nil {
				lock.Lock()
				if n >= 0 && n < len(samples) {
					s := samples[n]
					s.receive(c, msg.Data.Topic, now.Sub(started.Add(s.at)))
				}
				lock.Unlock()
			}
		}
	}
}

func (c *client) send(kind string, body map[string]any) chan ctrl {
	ch := make(chan ctrl, 1)
	c.lock.Lock()
	defer c.lock.Unlock()
	c.next++
	id := strconv.Itoa(c.next)
	body["id"] = id
	c.wait[id] = ch
	c.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if c.ws.WriteJSON(map[string]any{kind: body}) != nil {
		c.gone.Store(true)
	}
	return ch
}

func (c *client) req(kind string, body map[string]any) (ctrl, error) {
	select {
	case r := <-c.send(kind, body):
		if r.Code >= 400 {
			return r, fmt.Errorf("%s: %d %s", kind, r.Code, r.Text)
		}
		return r, nil
	case <-time.After(20 * time.Second):
		return ctrl{}, fmt.Errorf("%s: 超时", kind)
	}
}

func (c *client) must(kind string, body map[string]any) error {
	_, err := c.req(kind, body)
	return err
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "准备失败：", err)
		os.Exit(1)
	}
}

// each 并发执行，准备阶段不压垮服务端。
func each(n, parallel int, f func(int) error) {
	slots, errs := make(chan struct{}, parallel), make(chan error, n)
	for i := range n {
		slots <- struct{}{}
		go func() { errs <- f(i); <-slots }()
	}
	for range n {
		check(<-errs)
	}
}

type quantiles struct {
	N             int
	P50, P95, P99 float64
	Max           float64
}

func summary(v []time.Duration) quantiles {
	if len(v) == 0 {
		return quantiles{}
	}
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	at := func(p float64) float64 {
		i := int(p*float64(len(v))+0.999999) - 1
		return float64(v[max(0, min(i, len(v)-1))].Microseconds()) / 1000
	}
	return quantiles{len(v), at(.5), at(.95), at(.99), at(1)}
}

var (
	nodes    = flag.String("url", "http://127.0.0.1:6060", "节点地址，逗号分隔，连接轮流分配")
	key      = flag.String("key", apiKey, "API key")
	scenario = flag.String("scenario", "hot", "hot | many | idle | storm | shared")
	users    = flag.Int("users", 50, "在线连接数，每个连接一个账号")
	size     = flag.Int("members", 5, "many、shared 场景每群人数")
	rate     = flag.Float64("rate", 20, "每秒发送的消息总数")
	slow     = flag.Int("slow", 0, "hot 场景中停止读取的连接数")
	flood    = flag.Float64("flood", 0, "一个账号额外的每秒发送数")
	backoff  = flag.String("backoff", "new", "storm 重连等待：new=1–3 秒起翻倍；old=2–2.6 秒起翻倍；none=立即")
	db       = flag.String("db", "", "数据库容器名，用于核对消息、去重行或统计重连语句数")
	legacy   = flag.Bool("legacy", false, "旧格式，不发送业务编号")
	senders  = flag.Int("senders", 0, "参与发送的人数，0 表示全部")
	warm     = flag.Duration("warm", 15*time.Second, "预热")
	length   = flag.Duration("time", 60*time.Second, "采样")
	bytes    = flag.Int("bytes", 200, "正文长度")
	label    = flag.String("label", "", "写入结果的标签")
	out      = flag.String("out", "", "追加一行 JSON 结果")
)

func main() {
	flag.Parse()
	bases := strings.Split(*nodes, ",")
	if *bytes < len(strconv.Itoa(int((*warm+*length).Seconds()*(*rate+*flood+float64(*ordinaryRate)))))+1 {
		check(fmt.Errorf("正文太短，不能容纳样本编号"))
	}
	run := strconv.FormatInt(time.Now().UnixNano()%1e9, 36)
	if *scenario == "shared" {
		study = loadCohort()
		run = "hot"
	}
	all := make([]*client, *users)
	connect := time.Now()
	each(*users, 8, func(i int) error {
		c, err := dial(bases[i%len(bases)])
		if err != nil {
			return err
		}
		login := fmt.Sprintf("bn%s%d", run, i)
		password := "bench-" + run
		if study != nil {
			password = os.Getenv("BENCH_PASSWORD")
		}
		secret := base64.StdEncoding.EncodeToString([]byte(login + ":" + password))
		var r ctrl
		if study != nil && len(study.Users) != 0 {
			r, err = c.req("login", map[string]any{"scheme": "basic", "secret": secret})
		} else {
			r, err = c.req("acc", map[string]any{"user": "new", "scheme": "basic", "secret": secret, "login": true,
				"desc": map[string]any{"public": map[string]any{"fn": login}}})
		}
		if err != nil {
			return err
		}
		c.index = i
		c.uid, _ = r.Params["user"].(string)
		c.token, _ = r.Params["token"].(string)
		all[i] = c
		return c.must("sub", map[string]any{"topic": "me"})
	})
	defer func() {
		if study != nil {
			// 整组实验用同一批账号，最后由独立项目一起回收。
			for _, c := range all {
				c.ws.Close()
			}
			return
		}
		each(len(all), 8, func(i int) error {
			if !all[i].gone.Load() {
				all[i].req("del", map[string]any{"what": "user", "hard": true})
			}
			return nil
		})
	}()

	per := *size
	if *scenario == "hot" {
		per = *users
	}
	var rooms []*room
	if study != nil {
		rooms = study.subscribe(all)
	} else if *scenario != "idle" {
		for i := 0; i+per <= *users; i += per {
			rooms = append(rooms, &room{members: all[i : i+per]})
		}
		each(len(rooms), 4, func(i int) error {
			g := rooms[i]
			// 群主轮流落在不同节点，群也就由不同节点承载。
			r, err := g.members[0].req("sub", map[string]any{"topic": "new" + strconv.Itoa(i),
				"set": map[string]any{"desc": map[string]any{"public": map[string]any{"fn": "压测群"}}}})
			if err != nil {
				return err
			}
			g.name = r.Topic
			for _, m := range g.members {
				m.group = g
				if m == g.members[0] {
					continue
				}
				if err := g.members[0].must("set", map[string]any{"topic": g.name,
					"sub": map[string]any{"user": m.uid, "mode": "JRWPS"}}); err != nil {
					return err
				}
				if err := m.must("sub", map[string]any{"topic": g.name}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	fmt.Fprintf(os.Stderr, "已就绪：%d 连接，%d 群，用时 %v\n", len(all), len(rooms), time.Since(connect).Round(time.Millisecond))

	if *scenario == "storm" {
		storm(all, rooms)
		return
	}
	normal := per
	if *slow > 0 && *scenario == "hot" {
		normal -= *slow
		for _, c := range all[*users-*slow:] {
			c.lock.Lock()
			c.slow = true
			c.lock.Unlock()
			c.reading.Lock()
			// 小接收缓冲，尽快把压力传回服务端。
			c.ws.NetConn().(*net.TCPConn).SetReadBuffer(16 << 10)
		}
	}
	started = time.Now().Add(*warm)
	var pending sync.WaitGroup
	if len(rooms) > 0 && *rate > 0 {
		var from []*client
		for _, c := range all {
			if c.group != nil && !c.slow {
				from = append(from, c)
			}
		}
		if study == nil {
			rand.Shuffle(len(from), func(i, j int) { from[i], from[j] = from[j], from[i] })
		}
		if *senders > 0 {
			from = from[:min(*senders, len(from))]
		}
		total, step := int((*warm+*length).Seconds()**rate), time.Duration(float64(time.Second) / *rate)
		publish := func(c *client, s *sample) {
			time.Sleep(time.Until(started.Add(s.at)))
			lock.Lock()
			i := len(samples)
			g := c.group
			if study != nil && !s.ordinary && !*separate {
				// 每轮轮换起始群，避免同一账号永远只发往一个群。
				g = rooms[(i+i/len(from))%*groupCount]
			}
			s.expect(g)
			var pkt map[string]any
			if study != nil {
				pkt = publication(g.name, i, *bytes, false)
				s.identify(c, pkt)
			}
			samples = append(samples, s)
			lock.Unlock()
			pending.Add(1)
			go func() {
				defer pending.Done()
				if pkt == nil {
					pkt = publication(g.name, i, *bytes, *legacy)
				}
				ch := c.send("pub", pkt)
				select {
				case r := <-ch:
					seq, _ := r.Params["seq"].(float64)
					lock.Lock()
					s.ack, s.code, s.seq = time.Since(started.Add(s.at)), r.Code, int(seq)
					lock.Unlock()
				case <-time.After(15 * time.Second):
				}
			}()
		}
		if *flood > 0 {
			// 超限的账号不参与普通发送。
			noisy := from[0]
			from = from[1:]
			pending.Add(1)
			go func() {
				defer pending.Done()
				for i := range int(length.Seconds() * *flood) {
					publish(noisy, &sample{at: time.Duration(float64(i) / *flood * float64(time.Second)), flood: true})
				}
			}()
		}
		if study != nil && *ordinaryRate > 0 {
			// 单独的 5 人群交替发，普通账号不加入热门群。
			other := all[*size:]
			groups := len(other) / ordinarySize
			pending.Add(1)
			go func() {
				defer pending.Done()
				for i := range int((*warm + *length).Seconds() * float64(*ordinaryRate)) {
					c := other[(i%groups)*ordinarySize+i/groups%ordinarySize]
					publish(c, &sample{at: time.Duration(i)*time.Second/time.Duration(*ordinaryRate) - *warm,
						identity: identity{ordinary: true}})
				}
			}()
		}
		for i := range total {
			at := time.Duration(i)*step - *warm
			if study != nil {
				// Avoid rounding a 120 Hz interval down repeatedly across the warmup boundary.
				at = time.Duration(float64(i)*float64(time.Second) / *rate) - *warm
			}
			publish(from[i%len(from)], &sample{at: at})
		}
		pending.Wait()
		time.Sleep(3 * time.Second) // 等最后的送达
	} else {
		time.Sleep(*warm + *length)
	}

	lost := 0
	for _, c := range all {
		if c.gone.Load() && !c.slow {
			lost++
		}
	}
	var recovery map[string]any
	if normal != per {
		recovery = recoverSlow(all[*users-*slow:])
	}
	lock.Lock()
	defer lock.Unlock()
	noisyCodes := map[string]int{}
	var acks, otherAcks []time.Duration
	var deliveries, noisy deliveryStats
	codes, sent, accepted := map[string]int{}, 0, 0
	for i, s := range samples {
		if s.code == 202 {
			accepted++
		}
		if s.at < 0 {
			continue
		}
		if s.flood || s.ordinary {
			noisyCodes[strconv.Itoa(s.code)]++
			if s.code == 202 {
				noisy.add(i, s)
				otherAcks = append(otherAcks, s.ack)
			}
			continue
		}
		sent++
		codes[strconv.Itoa(s.code)]++
		if s.code == 202 {
			acks = append(acks, s.ack)
			deliveries.add(i, s)
		}
	}
	result := map[string]any{
		"label": *label, "scenario": *scenario, "at": time.Now().Format(time.RFC3339), "nodes": len(bases),
		"users": *users, "groups": len(rooms), "members": per, "rate": *rate, "bytes": *bytes, "seconds": length.Seconds(),
		"legacy": *legacy, "sent": sent, "codes": codes, "accepted_per_s": float64(len(acks)) / length.Seconds(),
		"disconnected": lost, "ack_ms": summary(acks),
	}
	deliveries.write(result)
	if study != nil {
		if *ordinaryRate > 0 {
			other := map[string]any{"rate": *ordinaryRate, "groups": len(rooms) - *groupCount, "members": ordinarySize,
				"codes": noisyCodes, "ack_ms": summary(otherAcks), "unknown": noisyCodes["0"] + noisyCodes["500"]}
			noisy.write(other)
			result["ordinary"] = other
			result["groups"] = *groupCount
		}
		study.report(result, accepted)
	} else if *db != "" && len(rooms) > 0 {
		verifyRows(result, rooms, accepted)
	}
	if recovery != nil {
		result["slow"] = recovery
	}
	if *flood > 0 {
		extra := map[string]any{"rate": *flood, "codes": noisyCodes}
		noisy.write(extra)
		result["flood"] = extra
	}
	emit(result)
}

func emit(result map[string]any) {
	line, _ := json.Marshal(result)
	fmt.Println(string(line))
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		check(err)
		f.Write(append(line, '\n'))
		f.Close()
	}
}

// Keep the sample number in the requested byte budget in both wire formats.
func publication(topic string, index, size int, legacy bool) map[string]any {
	prefix := strconv.Itoa(index) + "|"
	msg := map[string]any{"topic": topic, "content": prefix + strings.Repeat("x", size-len(prefix))}
	if !legacy {
		msg["head"] = map[string]string{"x-im-cmid": crand.Text()}
	}
	return msg
}

type receipt struct {
	first  time.Duration
	copies int
}
type deliveryIssue struct {
	Sample   int `json:"sample"`
	Receiver int `json:"receiver"`
	Copies   int `json:"copies"`
}
type deliveryStats struct {
	wanted, repeated, unexpected int
	outOfOrder, wrongSeq         int
	got                          []time.Duration
	issues                       []deliveryIssue
}

func (s *sample) expect(g *room) {
	s.topic = g.name
	s.targets = make(map[*client]receipt, len(g.members))
	for _, c := range g.members {
		if !c.slow {
			s.targets[c] = receipt{}
		}
	}
}
func (s *sample) receive(c *client, topic string, d time.Duration) {
	r, ok := s.targets[c]
	if !ok || s.topic != topic {
		s.unexpected++
		return
	}
	if r.copies == 0 {
		r.first = d
	}
	r.copies++
	s.targets[c] = r
}
func (ds *deliveryStats) add(index int, s *sample) {
	ds.outOfOrder += s.outOfOrder
	for _, seq := range s.sequences {
		if seq != s.seq {
			ds.wrongSeq++
		}
	}
	ds.unexpected += s.unexpected
	for c, r := range s.targets {
		ds.wanted++
		if r.copies != 1 {
			ds.issues = append(ds.issues, deliveryIssue{index, c.index, r.copies})
		}
		if r.copies != 0 {
			ds.got = append(ds.got, r.first)
			ds.repeated += r.copies - 1
		}
	}
}
func (ds *deliveryStats) write(result map[string]any) {
	if study != nil {
		result["out_of_order"], result["wrong_seq"] = ds.outOfOrder, ds.wrongSeq
	}
	result["deliveries_wanted"], result["deliveries"] = ds.wanted, len(ds.got)
	result["delivered_per_s"] = float64(len(ds.got)) / length.Seconds()
	result["missing"], result["repeated"], result["unexpected"] = ds.wanted-len(ds.got), ds.repeated, ds.unexpected
	result["receive_ms"] = summary(ds.got)
	if len(ds.issues) > 0 {
		result["delivery_issues"] = ds.issues
	}
}

// Every room is created for this run. Count before account cleanup, including
// warmup and the noisy sender; only measured acknowledgements enter the rates.
func verifyRows(result map[string]any, rooms []*room, accepted int) {
	names := make([]string, len(rooms))
	for i, g := range rooms {
		names[i] = fmt.Sprintf("0x%x", g.name)
	}
	where := " WHERE topic IN (" + strings.Join(names, ",") + ")"
	query := "SELECT COUNT(*) FROM messages" + where
	if !*legacy {
		query += "; SELECT COUNT(*) FROM msgdedup" + where
	}
	raw, err := exec.Command("docker", "exec", *db, "bash", "-c", `MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -N tinode -e "$1"`, "bench", query).Output()
	check(err)
	counts := strings.Fields(string(raw))
	if (*legacy && len(counts) != 1) || (!*legacy && len(counts) != 2) {
		check(fmt.Errorf("数据库核对缺少计数"))
	}
	result["accepted_total"] = accepted
	matched := true
	for i, value := range counts {
		n, err := strconv.Atoi(value)
		check(err)
		result[[]string{"message_rows", "dedup_rows"}[i]] = n
		matched = matched && accepted == n
	}
	result["row_counts_match"] = matched
}
