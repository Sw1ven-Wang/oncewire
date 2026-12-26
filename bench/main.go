// 压测客户端：同一进程内收发并计时。延迟从“计划发送时刻”算起，服务端变慢时不会漏记排队时间。
// 场景：hot=所有人在一个群；many=人数相同但分到多个小群；idle=只保持连接。
package main

import (
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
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
	ws    *websocket.Conn
	lock  sync.Mutex
	next  int
	wait  map[string]chan ctrl
	uid   string
	group *room
	gone  atomic.Bool
}

// room 是一个群。got 按发送编号记录每条消息被送达的次数。
type room struct {
	name    string
	members []*client
}

type sample struct {
	at  time.Duration // 相对采样开始的计划时刻
	ack time.Duration // 0 表示没有确认
	got []time.Duration
	// 确认码，0=超时或断线
	code  int
	extra int // 重复送达
}

var (
	lock    sync.Mutex
	samples []*sample
	started time.Time
	pad     string
)

func dial(base string) (*client, error) {
	u, _ := url.Parse(base)
	u.Scheme = strings.Replace(u.Scheme, "http", "ws", 1)
	u.Path = "/v0/channels"
	u.RawQuery = "apikey=" + *key
	ws, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		return nil, err
	}
	c := &client{ws: ws, wait: map[string]chan ctrl{}}
	go c.read()
	return c, c.must("hi", map[string]any{"ver": "0.25", "ua": "bench/1"})
}

func (c *client) read() {
	defer c.gone.Store(true)
	for {
		_, raw, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		now := time.Now()
		var msg struct {
			Ctrl *ctrl
			Data *struct {
				Topic   string
				Content json.RawMessage
			}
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
			var text string
			json.Unmarshal(msg.Data.Content, &text)
			head, _, _ := strings.Cut(text, "|")
			if n, err := strconv.Atoi(head); err == nil {
				lock.Lock()
				if n < len(samples) {
					s := samples[n]
					s.got = append(s.got, now.Sub(started.Add(s.at)))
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
	scenario = flag.String("scenario", "hot", "hot | many | idle")
	users    = flag.Int("users", 50, "在线连接数，每个连接一个账号")
	size     = flag.Int("members", 5, "many 场景每群人数")
	rate     = flag.Float64("rate", 20, "每秒发送的消息总数")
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
	pad = strings.Repeat("x", max(0, *bytes-12))
	run := strconv.FormatInt(time.Now().UnixNano()%1e9, 36)
	all := make([]*client, *users)
	connect := time.Now()
	each(*users, 8, func(i int) error {
		c, err := dial(bases[i%len(bases)])
		if err != nil {
			return err
		}
		login := fmt.Sprintf("bn%s%d", run, i)
		secret := base64.StdEncoding.EncodeToString([]byte(login + ":bench-" + run))
		r, err := c.req("acc", map[string]any{"user": "new", "scheme": "basic", "secret": secret, "login": true,
			"desc": map[string]any{"public": map[string]any{"fn": login}}})
		if err != nil {
			return err
		}
		c.uid, _ = r.Params["user"].(string)
		all[i] = c
		return c.must("sub", map[string]any{"topic": "me"})
	})
	defer func() {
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
	if *scenario != "idle" {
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

	started = time.Now().Add(*warm)
	var pending sync.WaitGroup
	if len(rooms) > 0 && *rate > 0 {
		var from []*client
		for _, c := range all {
			if c.group != nil {
				from = append(from, c)
			}
		}
		rand.Shuffle(len(from), func(i, j int) { from[i], from[j] = from[j], from[i] })
		if *senders > 0 {
			from = from[:min(*senders, len(from))]
		}
		total, step := int((*warm+*length).Seconds()**rate), time.Duration(float64(time.Second) / *rate)
		for i := range total {
			s := &sample{at: time.Duration(i)*step - *warm}
			time.Sleep(time.Until(started.Add(s.at)))
			lock.Lock()
			samples = append(samples, s)
			lock.Unlock()
			c := from[i%len(from)]
			pending.Add(1)
			go func() {
				defer pending.Done()
				ch := c.send("pub", map[string]any{"topic": c.group.name, "content": fmt.Sprintf("%d|%s", i, pad)})
				select {
				case r := <-ch:
					s.ack, s.code = time.Since(started.Add(s.at)), r.Code
				case <-time.After(15 * time.Second):
				}
			}()
		}
		pending.Wait()
		time.Sleep(3 * time.Second) // 等最后的送达
	} else {
		time.Sleep(*warm + *length)
	}

	lock.Lock()
	defer lock.Unlock()
	var acks, got []time.Duration
	codes, sent, want, extra := map[string]int{}, 0, 0, 0
	for _, s := range samples {
		if s.at < 0 {
			continue
		}
		sent++
		codes[strconv.Itoa(s.code)]++
		if s.code == 202 {
			acks = append(acks, s.ack)
			want += per
			extra += max(0, len(s.got)-per)
			got = append(got, s.got[:min(len(s.got), per)]...)
		}
	}
	lost := 0
	for _, c := range all {
		if c.gone.Load() {
			lost++
		}
	}
	result := map[string]any{
		"label": *label, "scenario": *scenario, "at": time.Now().Format(time.RFC3339), "nodes": len(bases),
		"users": *users, "groups": len(rooms), "members": per, "rate": *rate, "bytes": *bytes, "seconds": length.Seconds(),
		"sent": sent, "codes": codes, "saved_per_s": float64(len(acks)) / length.Seconds(),
		"deliveries_wanted": want, "deliveries": len(got), "delivered_per_s": float64(len(got)) / length.Seconds(),
		"missing": want - len(got), "repeated": extra, "disconnected": lost,
		"ack_ms": summary(acks), "receive_ms": summary(got),
	}
	line, _ := json.Marshal(result)
	fmt.Println(string(line))
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		check(err)
		f.Write(append(line, '\n'))
		f.Close()
	}
}
