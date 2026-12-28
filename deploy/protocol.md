# 修改集群协议前

协议号描述节点间 RPC，与网页协议、构建号和库版本分开。发布范围和停机条件见[升级与回滚](README.md#集群升级与回滚)。每次修改先写兼容性测试。若固定样本改变，先提协议版本，保留旧描述符和旧样本。

## 连接

每条 TCP 连接的前两次调用同步完成。先 `Cluster.Hello` 交换起点、终点、进程指纹、连接代次和发布信息（协议、最低协议、窗口下限、构建号），双方分别判断兼容性。再用协商版本发第一次 Ping。只有成功后才发布连接、记录租约确认和分发其它 RPC。首包不对直接拒绝，无 Hello 的对端报方法不存在，不能回落到旧 Ping。重连须重新协商。当前只有两种固定格式，不另设能力位。

按每一跳自己的连接选择编码，转发时重新构造下一跳支持的格式。不能把上游版本当成下游版本，也不能把新语义塞进旧端会透传的接口或消息头。不能无损降级时，先阻止发起该操作，或提高最低协议。新字段只有在缺失、为零、被忽略三种情况下均安全，才可作为可选信息。

| 调用和类型 | 保持的约定 |
| --- | --- |
| Hello，`ClusterHello` | 固定协商入口，不能依赖对端忽略的字段决定准入 |
| Ping，`ClusterPing`、`ClusterPingV2` | 签名、代次、节点、指纹含义不变。协议 2 单独附加正整数 `SchemaAtStart` 用于检查启动库版本，协议 1 发送原结构。布尔回复表示签名匹配 |
| TopicMaster，`ClusterReq` | 保留请求枚举值、会话来源、离开和代理消失的区别。按请求类型检查 `CliMsg`、`SrvMsg` 和 `Sess`。嵌套 `ClusterSess` 的身份、权限、后台状态不可静默改变。`ClusterSessUpdate` 仅用于本机通道 |
| TopicProxy，`ClusterResp` | 校验双方代次。普通回复带 `SrvMsg`，历史批次用 `Batch/More`，重置用 `Reset/ResetChan`，后两种可无 `SrvMsg`。旧代码可能直接解引用 |
| Route，`ClusterRoute` | 保留签名、来源、指纹和非空 `SrvMsg`。不能借用批次或重置语义 |
| UserCacheUpdate，`UserCacheReq` | 未读增量、绝对值、用户删除和推送不可混用。逐目的节点重新生成请求 |
| TopicGone，字符串，UserGone，`ClusterUserGone` | 保留话题名、会话实例、用户和最终删除语义。字符串改结构体要新方法 |
| Health，`ClusterHealth`，Vote，`ClusterVoteRequest/Response` | 领导者、任期、成员表、签名和票义不能变。其余方法的布尔回复仍沿用各自成功、拒绝或占位的含义 |

## 固定样本

运行 `go -C chat test -tags mysql ./server -run 'Test(GobCompatibility|UnregisteredReader|GoldenCluster|LegacyPingCannotJoin|ConnectionIdentity|Roll)'`。在独立进程中对照[固定字节](../chat/server/testdata/)和解码值，再跑[真实节点矩阵](../reports/rolling.md)。

gob 忽略不认识的字段，缺字段在新对象中为零，复用对象可能残留旧值。指针按值编码，指向零整数可能变 nil，空结构体指针可保留。切片内 nil 指针和接口内有类型的 nil 指针编码失败。陌生枚举值能到达业务层，整数改符号会解码失败。`map[string]any` 的内置值可传，嵌套 map 或新具体类型经接口传递前须在两端注册同名类型。升级测试覆盖只注册发送端时接收失败。
