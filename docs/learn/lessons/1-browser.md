# 第一课　浏览器：点击发送之后

[返回目录](../README.md)

**现象**：断网时发消息，气泡显示“待确认”。刷新页面，气泡还在；恢复网络，它自动变成一个对勾（服务端已接收），对方只收到一条。

**原因**：消息先写进浏览器本地数据库（IndexedDB，刷新后仍在），再发给服务端。得到确认才删除。

| 函数 | 输入 | 输出 / 作用 |
| --- | --- | --- |
| [`clientId`](../../../webapp/src/lib/outbox.js#L5) | 无 | 128 位随机业务编号 |
| [`enqueue`](../../../webapp/src/lib/outbox.js#L110) | 会话、消息 | 写入本地数据库，成功后才显示气泡 |
| [`run`](../../../webapp/src/lib/outbox.js#L558) | 一条待发记录 | 保证同一条同时只有一次发送，多个标签页也不例外 |
| [`attempt`](../../../webapp/src/lib/outbox.js#L604) | 同上 | 订阅会话、发送、判断结果 |
| [`recordFailure`](../../../webapp/src/lib/outbox.js#L759) | 错误 | 区分“确定失败”和“结果未知”，后者安排重试 |

**要点**：写入本地失败就不发送，也不显示气泡。发送内容取自当时存下的记录，不取自界面上的气泡，所以重试不会夹带后来的改动。

**断点**：在浏览器按 F12，“源代码”面板按 Ctrl+P 打开 `outbox.js`，在 `attempt` 中 `current.attempts++` 一行点行号。发一条消息，程序停下后看 `current.id`（业务编号）。单步执行到 `publishMessage`，此时还没有得到确认。

**练习**：连续发两条完全相同的“你好”。它们的业务编号相同吗？服务端会合并吗？在“网络”面板的 WebSocket 消息里核对。

<details><summary>参考答案</summary>

不同，也不会合并。编号在每次点击时生成，与正文无关。每次点击是一次新的发送，因此产生两个序号。单测 `same text sent intentionally twice yields distinct IDs and server sequences` 验证了这一点：

```bash
cd webapp && npx jest --runInBand src/lib/outbox.test.js -t "same text"
```
</details>

下一课：[Go 服务端收包](2-receive.md)
