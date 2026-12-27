// shared 场景在一个独立的测试库里重复使用同一批账号和群。
// 每次只订阅指定的群，所有群的接收端都是前 members 个账号。
package main

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	ordinaryRate = flag.Int("ordinary-rate", 0, "shared 场景按 5 人一组加入独立的普通群，每秒合计发多少条")
	groupCount   = flag.Int("groups", 1, "shared 场景的群数，全部成员加入每个群")
	separate     = flag.Bool("separate", false, "shared 场景把账号分到互不重叠的等大群")
	tailSize     = flag.Int("ack-tail", 0, "shared 场景另存最慢的若干次确认及逐秒分位数")
	stateFile    = flag.String("cohort", "", "shared 场景的账号和群实例清单")
	study        *cohort
)

type cohort struct {
	Users     []string
	Rooms     []sharedRoom
	unmatched int
}
type sharedRoom struct {
	Name          string
	Members, Last int
	Instance      int64
}

const ordinarySize = 5

func subscribers(all []*client, i, hot, members int) []*client {
	if *separate {
		group := make([]*client, members)
		for j := range group {
			group[j] = all[i+j*hot]
		}
		return group
	}
	if i < hot {
		return all[:members]
	}
	from := members + (i-hot)*ordinarySize
	return all[from : from+ordinarySize]
}

func activeGroups() int {
	if *ordinaryRate > 0 {
		return *groupCount + (*users-*size)/ordinarySize
	}
	return *groupCount
}

func loadCohort() *cohort {
	if *separate && (*ordinaryRate != 0 || *groupCount**size != *users) {
		check(fmt.Errorf("分组时账号数必须等于群数乘以每群人数，不能再设普通群"))
	}
	if *ordinaryRate < 0 || *ordinaryRate > 0 && (*users <= *size || (*users-*size)%ordinarySize != 0) {
		check(fmt.Errorf("普通群需要额外的账号，人数应为 5 的正整数倍"))
	}
	if *stateFile == "" || *db == "" || os.Getenv("BENCH_PASSWORD") == "" || *size < 1 || *size > *users ||
		*senders < 1 || *senders > *users || (!*separate && *senders > *size) || *groupCount < 1 || *flood != 0 || *slow != 0 || *legacy {
		check(fmt.Errorf("shared 需要独立测试库、账号清单和有效的发送者、接收者、群数"))
	}
	c := new(cohort)
	if b, err := os.ReadFile(*stateFile); !os.IsNotExist(err) {
		check(err)
		check(json.Unmarshal(b, c))
		if len(c.Users) != *users {
			check(fmt.Errorf("账号数变化"))
		}
	}
	return c
}

func (c *cohort) subscribe(all []*client) []*room {
	var users []string
	for _, m := range all {
		if m.uid == "" {
			check(fmt.Errorf("账号无编号"))
		}
		users = append(users, m.uid)
	}
	if c.Users != nil && !slices.Equal(c.Users, users) {
		check(fmt.Errorf("账号发生变化"))
	}
	c.Users = users
	for len(c.Rooms) < activeGroups() {
		c.Rooms = append(c.Rooms, sharedRoom{})
	}
	rooms := make([]*room, activeGroups())
	each(len(rooms), 4, func(i int) error {
		state := &c.Rooms[i]
		name := state.Name
		if name == "" {
			name = "new" + strconv.Itoa(i)
		}
		members := subscribers(all, i, *groupCount, *size)
		owner := members[0]
		r, err := owner.req("sub", map[string]any{"topic": name})
		if err != nil {
			return err
		}
		if state.Name != "" && r.Topic != state.Name {
			return fmt.Errorf("群名变化")
		}
		state.Name = r.Topic
		g := &room{name: r.Topic, members: members}
		rooms[i] = g
		for n, m := range g.members {
			if m == owner {
				continue
			}
			if n >= state.Members {
				if err := owner.must("set", map[string]any{"topic": g.name, "sub": map[string]any{"user": m.uid, "mode": "JRWPS"}}); err != nil {
					return err
				}
			}
			if err := m.must("sub", map[string]any{"topic": g.name}); err != nil {
				return err
			}
		}
		state.Members = max(state.Members, len(g.members))
		return nil
	})
	for i, g := range rooms {
		if *separate || i == 0 || i >= *groupCount {
			for _, m := range g.members {
				m.group = g
			}
		}
		state := &c.Rooms[i]
		rows := studySQL(fmt.Sprintf("SELECT id,seqid FROM topics WHERE name=0x%x", g.name))
		var instance int64
		var seq int
		if len(rows) != 1 {
			check(fmt.Errorf("群不存在"))
		}
		_, err := fmt.Sscan(rows[0], &instance, &seq)
		check(err)
		if state.Instance != 0 && (state.Instance != instance || state.Last != seq) {
			check(fmt.Errorf("群实例或起始序号变化"))
		}
		state.Instance = instance
		state.Last = seq
	}
	return rooms
}

type delivery struct {
	Topic, From string
	Seq         int
	Head        struct {
		CMID string `json:"x-im-cmid"`
	}
	Content json.RawMessage
}
type identity struct {
	sender     *client
	id         string
	digest     [sha256.Size]byte
	sequences  []int
	outOfOrder int
	ordinary   bool
}

func (s *sample) identify(sender *client, pkt map[string]any) {
	s.sender = sender
	s.id = pkt["head"].(map[string]string)["x-im-cmid"]
	s.digest = sha256.Sum256([]byte(pkt["content"].(string)))
	s.sequences = make([]int, 0, len(s.targets))
}

func (c *client) checkOrder(d *delivery) bool {
	if c.last == nil {
		c.last = make(map[string]int)
	}
	last := c.last[d.Topic]
	c.last[d.Topic] = max(last, d.Seq)
	return d.Seq >= last
}

func (s *sample) checkDelivery(c *client, d *delivery, digest [sha256.Size]byte, elapsed time.Duration) bool {
	if _, ok := s.targets[c]; !ok || d.Topic != s.topic || d.From != s.sender.uid || d.Head.CMID != s.id || digest != s.digest {
		s.unexpected++
		return false
	}
	if !c.checkOrder(d) {
		s.outOfOrder++
	}
	s.sequences = append(s.sequences, d.Seq)
	s.receive(c, d.Topic, elapsed)
	return true
}

func studySQL(query string) []string {
	raw, err := exec.Command("docker", "exec", *db, "bash", "-c", `MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -BN tinode -e "$1"`, "bench", query).Output()
	check(err)
	if len(raw) == 0 {
		return nil
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
}

// 同一个序号或业务编号不能抵消另一条的缺失。只比较摘要，不取回正文。
func (c *cohort) matchRows(sent []*sample, rows []string) bool {
	instances := map[string]int64{}
	last := map[string]int{}
	for _, r := range c.Rooms {
		instances[r.Name] = r.Instance
		last[r.Name] = r.Last
	}
	want := make(map[string]bool, len(rows))
	for _, s := range sent {
		if s.code != 202 {
			continue
		}
		last[s.topic]++
		key := fmt.Sprintf("%s\t%d\t%d\tbnhot%d\t%s\t%x\t1", s.topic, instances[s.topic], s.seq, s.sender.index, s.id, s.digest)
		if want[key] {
			return false
		}
		want[key] = true
	}
	for _, row := range rows {
		if !want[row] {
			return false
		}
		f := strings.SplitN(row, "\t", 4)
		seq, err := strconv.Atoi(f[2])
		if err != nil || seq > last[f[0]] {
			return false
		}
		delete(want, row)
	}
	return len(want) == 0
}

// 只取采样期内的成功确认，按计划发送时刻归秒。每对数值分别为从采样
// 起点算起的发送偏移、从计划发送到确认的耗时，两者单位均为微秒。
func ackTail(sent []*sample, n int) ([][2]int64, map[int]quantiles) {
	var rows [][2]int64
	bins := map[int][]time.Duration{}
	for _, s := range sent {
		if s.at < 0 || s.code != 202 || s.ordinary || s.flood {
			continue
		}
		rows = append(rows, [2]int64{s.at.Microseconds(), s.ack.Microseconds()})
		second := int(s.at / time.Second)
		bins[second] = append(bins[second], s.ack)
	}
	slices.SortStableFunc(rows, func(a, b [2]int64) int { return cmp.Compare(b[1], a[1]) })
	seconds := map[int]quantiles{}
	for second, times := range bins {
		seconds[second] = summary(times)
	}
	return rows[:min(len(rows), n)], seconds
}

func (c *cohort) report(result map[string]any, accepted int) {
	if *tailSize > 0 {
		result["slowest_us"], result["ack_by_second_ms"] = ackTail(samples, *tailSize)
	}
	// SQL 与分段计数都覆盖完整的预热、采样和排空期。
	var where []string
	for _, r := range c.Rooms[:activeGroups()] {
		where = append(where, fmt.Sprintf("(topic=0x%x AND seqid>%d)", r.Name, r.Last))
	}
	cond := strings.Join(where, " OR ")
	rows := studySQL(`SELECT m.topic,t.id,m.seqid,SUBSTRING_INDEX(a.uname,':',-1),
        JSON_UNQUOTE(JSON_EXTRACT(m.head,'$."x-im-cmid"')),SHA2(JSON_UNQUOTE(m.content),256),d.cmid IS NOT NULL
        FROM (SELECT * FROM messages WHERE ` + cond + `) m
        JOIN topics t ON t.name=m.topic
        LEFT JOIN auth a ON a.userid=m.` + "`from`" + ` AND a.scheme='basic'
        LEFT JOIN msgdedup d ON d.topic=m.topic AND d.userid=a.userid AND d.seqid=m.seqid
            AND d.cmid=JSON_UNQUOTE(JSON_EXTRACT(m.head,'$."x-im-cmid"'))`)
	keys, err := strconv.Atoi(studySQL("SELECT COUNT(*) FROM msgdedup WHERE " + cond)[0])
	check(err)
	result["message_rows"], result["dedup_rows"], result["accepted_total"] = len(rows), keys, accepted
	result["row_counts_match"] = len(rows) == accepted && keys == accepted
	result["rows_match"] = c.matchRows(samples, rows)
	result["senders"] = *senders
	result["warm_s"] = warm.Seconds()
	result["start"] = started.Add(-*warm).Format(time.RFC3339Nano)
	result["sample_start"] = started.Format(time.RFC3339Nano)
	result["cohort_digest"] = fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(c.Users, ","))))
	result["first_room"] = c.Rooms[0].Instance
	result["first_room_base"] = c.Rooms[0].Last
	codes := result["codes"].(map[string]int)
	unknown := codes["0"] + codes["500"]
	result["unknown"] = unknown
	result["rejected"] = result["sent"].(int) - codes["202"] - unknown
	counts := map[int]int{}
	var total deliveryStats
	for i, s := range samples {
		counts[s.code]++
		if s.code == 202 {
			total.add(i, s)
		} else {
			total.unexpected += s.unexpected + len(s.sequences)
			if _, ok := result["first_error"]; !ok && s.at >= 0 {
				planned := started.Add(s.at)
				failure := map[string]any{"index": i, "code": s.code, "planned": planned.Format(time.RFC3339Nano)}
				if s.code != 0 {
					failure["reply"] = planned.Add(s.ack).Format(time.RFC3339Nano)
				}
				result["first_error"] = failure
			}
		}
	}
	result["codes_total"] = counts
	result["wanted_total"] = total.wanted
	result["audit_total"] = map[string]any{"missing": total.wanted - len(total.got), "repeated": total.repeated,
		"unexpected": total.unexpected + c.unmatched, "out_of_order": total.outOfOrder, "wrong_seq": total.wrongSeq}
	// 对照组每次重连都核对同一批账号、会话实例和上一次的末尾序号。
	changes := map[string]int{}
	for _, s := range samples {
		if s.code == 202 {
			changes[s.topic]++
		}
	}
	for i := range c.Rooms {
		c.Rooms[i].Last += changes[c.Rooms[i].Name]
	}
	b, err := json.Marshal(c)
	check(err)
	check(os.WriteFile(*stateFile, b, 0600))
}
