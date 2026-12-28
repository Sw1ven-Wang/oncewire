# 第六课　集群路由：三台服务器怎样当一台用

[返回目录](../README.md)

**现象**：Alice 连在节点 0，Bob 连在节点 1，两人聊天和单机没有区别。停掉一个节点，几秒后恢复正常，消息不丢不重。

**原因**：每个会话只由一个节点负责，叫做它的**主节点**。其他节点收到请求就转给主节点。这样序号始终由一处分配。

| 函数 | 输入 | 输出 / 作用 |
| --- | --- | --- |
| [`nodeForTopic`](../../../chat/server/cluster.go#L1060) | 会话名 | 负责它的节点。每个节点算出的结果相同 |
| [`routeToTopicMaster`](../../../chat/server/cluster.go#L1283) | 请求 | 转发给主节点 |
| [`TopicMaster`](../../../chat/server/cluster.go#L645) | 转来的请求 | 主节点上的入口，交给会话协程 |
| [`TopicProxy`](../../../chat/server/cluster.go#L857) | 主节点的答复 | 送回客户端所连的节点 |
| [`leaseHeld`](../../../chat/server/cluster_lease.go#L86) | 无 | 本节点此刻是否还有资格当主节点 |

**要点**：节点之间断网时，被隔开的节点可能以为自己还是主节点。为此引入**租约**：主节点必须在限期内得到多数节点确认，否则停止受理写入。三个节点里最多一边能凑够两个，所以不会出现两个主节点各发各的序号。

**断点**：

```bash
cd chat && go run github.com/go-delve/delve/cmd/dlv@v1.28.0 test --build-flags="-tags=mysql" ./server -- -test.run '^TestMinorityRejectsWrites$'
(dlv) break (*Cluster).isPartitioned
(dlv) continue
(dlv) stack
```

**练习**：为什么用三个节点，不用两个？

<details><summary>参考答案</summary>

两个节点断开后，每边都只有一票，谁也凑不够多数，整个集群只能停止写入。三个节点坏一个还剩两票，可以继续。运行下面的实验，看被隔离节点的表现：

```bash
scripts/lab.sh cluster up
node tests/cluster_failover.mjs kill
```

脚本会杀掉一个节点并持续发送，最后逐条核对：每个编号在数据库中恰好一行。
</details>

下一课：[文件上传](7-upload.md)
