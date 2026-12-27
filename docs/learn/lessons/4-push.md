# 第四课　实时推送：一次保存，多次送达

[返回目录](../README.md)

**现象**：群里有 100 人在线，一条消息几毫秒内都能看到。有人卡住时，其他人照常收发。

**原因**：消息只写一次数据库，然后给每个在线连接的发送队列各放一份。

| 函数 | 输入 | 输出 / 作用 |
| --- | --- | --- |
| [`saveAndBroadcastMessage`](../../../chat/server/topic.go#L1350) | 已通过权限检查的消息 | 保存单条消息，交给 `finishMessage` 结算 |
| [`finishMessage`](../../../chat/server/topic.go#L1411) | 一条消息的保存结果 | 答复发送者，触发推送。批量提交时按顺序逐条调用 |
| [`recoverBroadcasts`](../../../chat/server/topic.go#L1518) | 目标序号 | 补推“已保存却没推送”的消息，保证先后顺序 |
| [`announceMessage`](../../../chat/server/topic.go#L1566) | 一条消息 | 推给在线的人，通知其余成员 |
| [`broadcastToSessions`](../../../chat/server/topic.go#L1832) | 一条消息 | 逐个检查读取权限，放入发送队列 |

**要点**：顺序是“先保存，再确认，后推送”。反过来的话，对方看到了消息，服务器却可能在保存前退出，消息就凭空消失。

三个数字不要混淆：**写入数**（保存了几条）、**送达数**（写入数 × 在线人数）、**已读数**（谁真的看过）。压测报告分别列出。

**断点**：

```bash
cd chat && go run github.com/go-delve/delve/cmd/dlv@v1.28.0 test --build-flags="-tags=mysql" ./server -- -test.run '^TestHandleBroadcastDataGroup$'
(dlv) break (*Topic).broadcastToSessions
(dlv) continue
(dlv) print len(t.sessions)
```

**练习**：发送者自己的其他设备也会收到这条消息吗？哪一段代码决定跳过谁？

<details><summary>参考答案</summary>

会。`SkipSid` 只跳过发出消息的那一个连接，而且仅在请求带 `noecho` 时设置；同一账号的其他连接照常收到。网页发送时不带 `noecho`，自己也会收到回显，并按序号与待发气泡合并。
</details>

下一课：[离线补拉](5-catchup.md)
