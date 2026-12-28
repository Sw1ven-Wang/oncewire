# 一条消息的旅行

[返回目录](README.md)

你在网页上点“发送”，气泡先显示“发送中”，随后变成一个对勾（服务端已接收）。对方几乎同时看到消息。这一页说明中间发生了什么，以及网络坏掉时如何补救。

先认识几个词：

- **业务编号**：网页在你点击发送时生成的随机编号，放在消息头 `x-im-cmid` 里。重试时一直用同一个。
- **序号（seq）**：服务端给会话里每条消息的编号，从 1 递增。
- **事务**：数据库的一组写入，要么全部生效，要么全部不生效。提交（commit）是生效的那一刻。
- **会话协程**：服务端每个会话有一个专门的处理线程（Go 里叫 goroutine），一次只处理一件事，因此序号不会乱。
- **待发箱**：浏览器本地数据库（IndexedDB）里还没得到确认的消息。

## 正常情况

```mermaid
sequenceDiagram
    autonumber
    participant A as Alice 的网页
    participant S as 服务端（会话协程）
    participant D as MySQL
    participant B as Bob 的网页
    A->>A: 写入待发箱，气泡显示“发送中”
    A->>S: pub（正文 + 业务编号）
    S->>D: 开始事务，锁住会话行
    D-->>S: 编号没有用过
    S->>D: 写消息、去重记录、会话最新序号
    Note over S,D: ★ 事务提交点：此后消息不会丢
    S-->>A: ctrl 202，带 seq
    A->>A: 移出待发箱，显示对勾（服务端已接收）
    S-->>B: data（正文 + seq）
    B->>B: 按 seq 合并并显示
    B-->>S: 停留在视野内后上报已读
    S-->>A: 对方已读
```

每一步在代码里的位置：

| 步骤 | 位置 |
| --- | --- |
| 写入待发箱 | [`enqueue`](../../webapp/src/lib/outbox.js#L110) |
| 发送并等待确认 | [`attempt`](../../webapp/src/lib/outbox.js#L604) |
| 服务端收包 | [`readLoop`](../../chat/server/hdl_websock.go#L46) → [`dispatchRaw`](../../chat/server/session.go#L599) → [`publish`](../../chat/server/session.go#L879) |
| 会话协程处理 | [`handlePubBroadcast`](../../chat/server/topic.go#L1639) → [`saveAndBroadcastMessage`](../../chat/server/topic.go#L1359) |
| 事务与去重 | [`saveMessageAttempt`](../../chat/server/db/mysql/message_save.go#L176) |
| 事务提交点 | [提交](../../chat/server/db/mysql/message_save.go#L268 "err = tx.Commit()") |
| 推送给在线的人 | [`broadcastToSessions`](../../chat/server/topic.go#L1856) |
| 确认后移出待发箱 | [`remove`](../../webapp/src/lib/outbox.js#L520) |

## 确认丢失时

最难处理的情况：服务端已经保存，确认却没送到。网页无法分辨“没收到”和“收到了但回信丢了”。

```mermaid
flowchart TD
    A[点击发送<br>生成业务编号，写入待发箱] --> B[发出消息<br>可见状态：发送中]
    B --> C{8 秒内收到确认？}
    C -- 是 --> Z[移出待发箱<br>可见状态：服务端已接收]
    C -- 否 --> D[可见状态：待确认<br>消息仍在待发箱]
    D --> E{恢复入口}
    E -- 网络恢复 --> F[自动重发，编号不变]
    E -- 刷新页面 --> G[从待发箱读回，编号不变] --> F
    E -- 点击重试 --> F
    F --> H{事务内查去重表}
    H -- 编号没用过 --> I[★ 提交：写入消息和去重记录] --> Z
    H -- 编号用过，内容相同 --> J[不再写入<br>返回原来的 seq，标 dup] --> Z
    H -- 编号用过，内容不同 --> K[409 拒绝<br>可见状态：发送失败]
```

- **事务提交点**是图中标 ★ 的两处。消息和去重记录在同一个事务里，不会只写入一半。
- **恢复入口**有三个：断线重连、刷新页面、手动重试。它们都走同一段代码 [`track`](../../webapp/src/lib/outbox.js#L465) → [`run`](../../webapp/src/lib/outbox.js#L558)。
- 自动重试最多 3 次，之后由用户决定。

## 离线的人怎样补齐

Bob 离线时，消息只存在 MySQL。Bob 回来后，网页比较“自己连续知道到第几条”和“会话最新序号”，把中间缺的按页拉回来。见 [`fill`](../../webapp/src/lib/history-sync.js#L184)。

实时推送也可能漏。收到第 42 条而第 41 条缺失时，网页会补拉第 41 条，不会假装已经连续。

## 自己验证

```bash
scripts/lab.sh fault up                       # 单独的故障构建，端口 6065，不影响主环境
BASE=http://127.0.0.1:6065 PROJECT=tinode-lab-fault node tests/m1-t04-fault.mjs
scripts/lab.sh fault down
```

预期看到 6 项 PASS：服务端在提交前、提交后、确认前等位置中断，最后每个编号都只有一条消息。

下一步：[源码导读第一课](lessons/1-browser.md)。
