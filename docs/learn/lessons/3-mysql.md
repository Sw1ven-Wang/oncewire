# 第三课　MySQL：一次事务保存一条消息

[返回目录](../README.md)

**现象**：同一条消息重试二十次，聊天记录里仍只有一条。两条正文相同的消息却会各自保留。

**原因**：数据库里有一张去重表 `msgdedup`，主键是（会话、发送者、业务编号）。主键不允许重复，这个约束由数据库保证，与服务端有几个节点无关。

| 函数 | 输入 | 输出 / 作用 |
| --- | --- | --- |
| [`publishHash`](../../../chat/server/topic.go#L1544) | 正文、消息头、附件 | 内容指纹，用来发现“同编号不同内容” |
| [`MessageSaveTransactional`](../../../chat/server/db/mysql/message_save.go#L60) | 消息、编号 | 遇到死锁等临时错误时重试整个事务 |
| [`saveMessageAttempt`](../../../chat/server/db/mysql/message_save.go#L94) | 同上 | 一次事务，返回序号和是否重复 |
| [`duplicate`](../../../chat/server/db/mysql/message_save.go#L36) | 已有记录 | 内容相同返回原序号，不同则报冲突 |

一次事务依次做：

1. [锁住会话行](../../../chat/server/db/mysql/message_save.go#L108 "SELECT seqid,state FROM topics WHERE name=? FOR UPDATE")，同一会话的保存排队进行。
2. 查去重表。已有记录就直接返回。
3. 写消息，序号为“当前最新 + 1”。
4. 写去重记录，更新会话最新序号，关联附件。
5. [提交](../../../chat/server/db/mysql/message_save.go#L188 "err = tx.Commit()")。前面任何一步失败，全部撤销。

**断点**：需要一个临时数据库。

```bash
docker run -d --rm --name learn-mysql --tmpfs /var/lib/mysql -e MYSQL_ROOT_PASSWORD=throwaway -p 127.0.0.1:13306:3306 mysql:8.4
export TEST_MYSQL_DSN='root:throwaway@tcp(127.0.0.1:13306)/?parseTime=true'   # 等约 20 秒
cd chat && go run github.com/go-delve/delve/cmd/dlv@v1.28.0 test --build-flags="-tags=mysql" ./server/db/mysql -- -test.run '^TestMessageRetry$'
(dlv) break (*adapter).saveMessageAttempt
(dlv) continue
(dlv) print key.ID
```

结束后 `docker stop learn-mysql`，数据随容器消失。

**练习**：如果把“写去重记录”移到事务提交之后，会出现什么问题？

<details><summary>参考答案</summary>

提交消息后、写去重记录前如果进程退出，消息已保存却没有记录。网页重试时查不到编号，会再写一条，用户看到重复消息。`TestMessageCommitFaults` 和 `TestMessageExit` 在提交前后分别中断，验证两者总是一起成功或一起失败：

```bash
cd chat && go test -tags "mysql faultinject" ./server/db/mysql -run 'TestMessageCommitFaults|TestMessageExit' -v
```
</details>

下一课：[实时推送](4-push.md)
