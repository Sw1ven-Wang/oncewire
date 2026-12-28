# 第二课　Go 服务端：收到一个包

[返回目录](../README.md)

**现象**：一个人网络很慢，其他人聊天不受影响。

**原因**：每个连接有两个独立的协程（goroutine，Go 的轻量线程），一个只读，一个只写。会话处理完消息，把结果放进连接的发送队列就去做别的事，不等网络。

| 函数 | 输入 | 输出 / 作用 |
| --- | --- | --- |
| [`readLoop`](../../../chat/server/hdl_websock.go#L46) | 网络字节 | 逐条读出，交给 `dispatchRaw`；连接断开时清理 |
| [`dispatchRaw`](../../../chat/server/session.go#L599) | 一条 JSON | 解析成结构体，日志只记长度，不记内容 |
| [`dispatch`](../../../chat/server/session.go#L628) | 结构体 | 检查身份，按类型分派 |
| [`publish`](../../../chat/server/session.go#L879) | 发送请求 | 放入所属会话的队列；队列满则答复 503 |
| [`queueOut`](../../../chat/server/session.go#L443) | 一条答复 | 放入本连接的发送队列，从不等待 |
| [`writeLoop`](../../../chat/server/hdl_websock.go#L108) | 发送队列 | 写到网络，定时发心跳 |

**要点**：`queueOut` 里的 `select … default` 表示“放得下就放，放不下马上返回失败”。如果在这里等待，一个慢连接就会卡住整个群。

放不下时，服务端会断开这个连接，并在日志写一行原因（`disconnecting a slow client`）。看上去很严厉，其实是保护用户：如果只丢掉放不下的消息而不断开，网页以为一切正常，就不会去补拉。断开后网页自动重连，从自己连续知道的位置补齐。

`publish` 在放入队列之前还会检查发送频率：每个账号每秒 10 条，可突发 30 条，超出答复 429，见 [`take`](../../../chat/server/limits.go#L151)。

**断点**：用单元测试停在收包处，不需要启动数据库。

```bash
cd chat && go run github.com/go-delve/delve/cmd/dlv@v1.28.0 test --build-flags="-tags=mysql" ./server -- -test.run '^TestDispatchPublish$'
(dlv) break (*Session).publish
(dlv) continue
(dlv) print msg.Pub.Content
```

**练习**：会话队列已满时，发送者会看到什么？找出对应的单元测试并运行。

<details><summary>参考答案</summary>

服务端答复 503。网页把它当作“结果未知”，稍后用同一编号重试，因此不会丢也不会重复。

```bash
cd chat && go test -tags mysql ./server -run TestDispatchPublishBroadcastChannelFull -v
```
</details>

下一课：[MySQL 存储](3-mysql.md)
