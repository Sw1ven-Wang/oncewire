# 验收报告

构建编号对应本仓库的提交。发布前重写过提交历史（隐藏邮箱、移除内部文档），报告与日志里的编号已按对应关系更新。

构建：`im-ad43a1e`，数据卷为空，全套重跑。例外：T13 的慢速上行在 `im-049a746` 上测得。环境：Linux x86_64，3 核、7.8 GB 内存，Docker 29，MySQL 8.4，Go 1.26.10，Node 24，Playwright Chromium。日期 2026-12-27。

同批验收随后只改了产品名称、图标和文档，另跑了网页单元测试（496/496）、M3（10/10）、浏览器 M1（6/6）以及全新克隆中的 T01、T14，全部通过。

> **更正**：之前各版报告有几处写得过满，现已重测或改写：
> - T14 曾写“再重新构建”通过，实际没有执行这一步。现在从全新克隆完整跑过。
> - T01 曾引用旧构建的记录，也没有核对重启后的正文。现在同一构建重启后重新登录，逐项核对。
> - T10 的延迟只属于小消息阶段。现在大、小消息分开列出。
> - T11 曾写“被隔离节点上的用户最长中断 8.0 秒”。那其实是断开两个节点间链路 8 秒时测得的，断得更久，中断也更久。现已改写。
> - T13 曾链接到崩溃日志和单机日志，已替换。

**结论：T01–T14 全部通过。** 有实测条件限制的项目在“未实测”中列出。

## 分项结果

| 编号 | 结果 | 实际数据 | 重跑命令 | 证据 |
| --- | --- | --- | --- | --- |
| T01 空环境启动 | 通过 | 全新克隆、空数据卷构建启动，三账号登录、私聊、群聊正常；重启后重新登录，发送人、序号、正文一致 | `tests/t01.sh` | [T01](evidence/final/t01-clean-clone.txt) |
| T02 丢确认重试 20 次 | 通过 | 1 条记录、1 个序号、两端各 1 个气泡，未读只加 1 | `node tests/run-m1.mjs`（P1、B2） | [M1](evidence/final/m1.txt) |
| T03 同文两次、编号冲突 | 通过 | 两条都保留；同编号不同内容返回 409 | 同上（P2、P3） | [M1](evidence/final/m1.txt) |
| T04 提交前失败、提交后退出 | 通过 | 6/6。前者没有写入，后者重试得到原序号 | `scripts/lab.sh fault up`（故障构建须与当前提交一致）；`BASE=http://127.0.0.1:6065 PROJECT=tinode-lab-fault node tests/m1-t04-fault.mjs` | [T04](evidence/final/t04-fault.txt) |
| T05 旧格式、重新登录、换账号 | 通过 | 旧格式可发送；换账号后看不到他人的待发消息 | `node tests/run-m1.mjs`（P5、B4、B5） | [M1](evidence/final/m1.txt) |
| T06 离线 1,000 条加补拉中 100 条 | 通过 | 与数据库可见集合逐条一致，含删除与乱序 | `node tests/run-m2.mjs` | [M2](evidence/final/m2.txt) |
| T07 多设备已读 | 通过 | 先报 90 后报 50，位置保持 90；后台标签页不清未读 | 同上 | [M2](evidence/final/m2.txt) |
| T08 移除成员 | 通过 | 订阅、发送、补拉、下载均被拒；合法成员正常 | 同上；集群另有 2 项 | [M2](evidence/final/m2.txt)、[集群](evidence/final/cluster-accept.txt) |
| T09 一万条混合高度消息 | 通过 | 阅读位置最大偏移 0.70 像素；同时存在的气泡最多 190 个；长任务 1 次，最长 63 毫秒；内存 12 MiB | `node tests/run-m3.mjs` | [M3](evidence/final/m3.txt) |
| T10 慢连接与批量重连 | 通过 | 慢连接被断开，重连后补齐 1,242 条且逐条一致；正常客户端 1,854 条连续、有序。接收 P95：小消息（20 字节）单机 8.1→11.8、集群 8.0→8.6 毫秒；大消息（125 KB，只观察、不设阈值）单机 46.4→36.8、集群 211.9→29.9 毫秒 | `node tests/m4-slow-client.mjs [cluster]` | [单机](evidence/final/t10-single.txt)、[集群](evidence/final/t10-cluster.txt) |
| T11 停止会话所在节点 | 通过 | 已确认消息不丢、不重。单次发送最慢：重启节点时 1.4 秒，强杀时 3.0 秒；断开两个节点间的链路 8 秒时，受影响的会话最长 9.3 秒发不出消息，断得更久就中断更久 | `node tests/cluster_failover.mjs restart`、`kill`；`node tests/cluster_pair_cut.mjs 8 1 2` | [停止节点](evidence/final/t11-failover.txt)、[断开链路](evidence/final/cluster-link-cut.txt)、[集群 24 步](evidence/final/cluster-accept.txt) |
| T12 热门群与多群、单账号超限 | 通过 | 一次发 80 条，接受 30、拒绝 50；其他账号全部成功，P95 单机 9.2、集群 15.5 毫秒 | `node tests/m5-limits.mjs [cluster]`、`node tests/m5-recovery.mjs` | [单机](evidence/final/t12-single.txt)、[集群](evidence/final/t12-cluster.txt)、[恢复](evidence/final/t12-recovery.txt)、[性能报告](performance.md) |
| T13 断点续传 | 通过 | 浏览器单机、集群各 20/20；只补缺少的 3 片，内容一致，只有一条附件消息；64 MiB 跨节点上传一致；上行 100 KB/s 用 276 秒、50 KB/s 用 399 秒传完，30 KB/s 传不完（下限约 45 KB/s） | `node tests/m6-upload.mjs`、`node tests/m6-chunked.mjs`（集群加 `NODES=地址,地址,地址`）、`RATE=100 node tests/m6-slow-link.mjs` | 浏览器 [单机](evidence/final/t13-browser.txt)、[集群](evidence/final/t13-browser-cluster.txt)、[协议](evidence/final/t13-protocol.txt)、[慢速上行](evidence/final/t13-slow-link.txt) |
| T14 升级与回退 | 通过 | 当时用全新克隆从 116 升到 118（[现行脚本升到 120](rolling.md#复现顺序与其它回归)），回退到原版，删除数据卷后用备份还原，再从源码重新构建并升级。每一步核对 41 条群消息、私聊和附件，全部一致 | `tests/m6-upgrade.sh` | [演练](evidence/final/t14-clean-clone.txt)、[备份与恢复](evidence/final/backup.txt) |

## 说明

- **M1–M3 测试在关闭单账号限速（`MSG_RATE=0`）时运行。** 这些脚本并行使用同一批演示账号，几秒内写入数千条，默认的每秒 10 条限制会拒绝它们（[首次运行因此失败 9 项](evidence/final/m2-with-limit-note.md)）。断言没有改动。限速本身在默认配置下由 T12 验证。
- 默认限速下另跑了 M1 的浏览器测试：[6/6](evidence/final/m1-browser-default-limit.txt)。
- 本次整套中，“断开链路后三个节点历史一致”失败一次，**原因是测试脚本**：每个连接最多同时处理 8 个历史请求，脚本一次发 9 个，被拒的那个被当成空历史。新旧构建各跑 12 轮诊断，583 次成功读取全部正确。脚本改为逐页读完整历史并与数据库逐条核对（比原来更严），重跑 12 轮全部通过：[记录](evidence/final/cluster-link-cut.txt)。
- 三次没有查明原因的单次失败，保留原始记录：
  - M2 的 `B_rejoin_read_late` 在 `im-cb8b395` 上超时一次，之后单独重复 18 次、整套 4 次都通过：[记录](evidence/final/m2-timeout-once.txt)。
  - T13 的“暂停后不再发送新分片”在 `im-f73d2a5` 的首次整套中失败一次。原检查在代理层计数，暂停前已发出的请求可能晚到；这只是推断，没有复现。改为在页面内记录实际发送后，22 次点击暂停后都没有再发：[记录](evidence/final/t13-browser.txt)。
  - 网页单元测试的“上传暂停”用例在修复期间失败过一次，单独和全量重跑都通过，本次全套也通过，原因未查明。
- T04 使用单独的故障构建（编译标签 `faultinject`），正式构建不含故障开关。

## 单元与集成测试

| 范围 | 结果 | 命令 |
| --- | --- | --- |
| Go 服务端，竞态检测 | 通过 | `go -C chat test -race -tags "mysql faultinject" ./server/` |
| Go，真实 MySQL 8.4，竞态检测 | 通过，1 项例外 | 先启动一次性数据库：`docker run -d --rm --name im-mysqltest -e MYSQL_ROOT_PASSWORD=throwaway -p 127.0.0.1:13306:3306 mysql:8.4`，再运行 `TEST_MYSQL_DSN='root:throwaway@tcp(127.0.0.1:13306)/?parseTime=true' go -C chat test -race -p 1 -tags mysql ./server/ ./server/db/mysql/ ./server/store/... ./server/media/...` |
| Go，上游自带的 MySQL 适配器测试 | 通过 | 需要 3306 端口的数据库；`TestUserUnreadCount` 的期望值已按新的未读规则修改，见 [改动说明](../docs/changes.md) |
| 网页与通信库 | 496/496 | `npm ci --prefix webapp`，再 `npm test --prefix webapp` |
| 启动脚本与测试脚本 | 8/8 | `node --test tests/lab.test.mjs tests/review-scripts.test.mjs` |

例外是上游自带的 `TestUidGeneratorInitConcurrent`：它并发初始化编号生成器，竞态检测报错。原版同样如此；服务只在启动时初始化一次，未改。

## 独立审查

数据库、权限和并发改动在编写之外单独做只读审查，有阻断项就修复后复审。

| 范围 | 结果 |
| --- | --- |
| M1–M3 | 多轮后 0 阻断 |
| M4、M5 | 四轮。第一轮 2 项阻断（过载后一直拒绝、消息卡在等待状态），第三轮 1 项阻断（历史加载被拒后窗口不断扩大），均已修；第四轮 0 阻断 |
| M6 | 第一轮 3 项阻断，已修；第二轮 0 阻断 |

第四轮留下的一般意见没有再改，影响限于：被拒重试后可能不显示未读分割线、多标签页下重发次序、成员失败提示偶尔要手动关闭。

## 交付后审查

交付后对全部代码重新审查，修复后又复查三轮，第三轮 0 阻断。

| 查出并修复的主要问题 | 影响 | 来源 | 回归测试 |
| --- | --- | --- | --- |
| 一方重复删除私聊，会删掉整个会话 | 对方的历史全部丢失 | 原版 | `tests/p2p-delete.mjs` |
| 集群换主时可能短暂出现两个主节点 | 序号冲突 | 本项目 | `tests/cluster_pair_cut.mjs` |
| 集群里双方删除私聊后重新开始，主节点仍用旧副本 | 新消息看不到，极少数情况下丢失 | 原版与本项目 | `tests/cluster_delete.mjs` |
| 集群里删除账号，其他节点收不到账号编号 | 该账号在其他节点仍保持登录；未登录的连接被误断 | 原版 | 同上 |
| 发送失败或过载后，同一会话的消息次序可能颠倒 | 后写的先到 | 本项目 | `webapp/src/lib/outbox.test.js` |
| 日志记录了下载地址中的令牌 | 能看日志的人可取得令牌 | 原版与本项目 | Go 单元测试 |

- 第三轮查出的加载循环（`f73d2a5`）按审查中验证过的办法修复，有单元测试，没有再送复查。
- 没有修的一般意见写在 [保留的限制](../docs/changes.md)。

## 第二次完整审查

上面的修复完成后，又完整审查了一次整个项目，不含权限与安全。查出 17 项：阻断 1、重要 8、一般 8。全部修复并逐组复核代码，两轮返工后通过，再重跑本报告的全套验收。

| 编号 | 问题 | 处理 | 验证 |
| --- | --- | --- | --- |
| F02 阻断 | 双方删除私聊后，离线设备的旧待发消息会重建会话并重复投递 | 每段私聊有自己的标识，旧待发须由用户确认 | [`tests/chat-instance.mjs`](evidence/final/chat-instance.txt)，单机、集群各 11/11 |
| F03、F08、F16 | 私聊重建后，网页或主节点仍沿用上一段的内容、已读和序号；可能写出没有会话的订阅 | 按标识清理旧副本；删除与加入在事务内互斥 | 同上；`tests/cluster_delete.mjs` 72 项 |
| F04 | 手动重试可让后写的消息先到 | 重试排队 | `webapp/src/lib/outbox.test.js` |
| F05、F06 | 已删除的编辑版本仍显示；删除记录超过一页时漏掉尾部 | 按版本自身序号清除；同一次删除完整返回 | 网页与 MySQL 单元测试 |
| F07、F15 | 空会话没有回收 | 启动空闲计时 | Go 单元测试 |
| F01、F09、F11、F17 | 备份不含附件；重新构建没有执行；干净目录跑不了部分测试 | 数据库与附件一起备份、校验、恢复；测试从新克隆执行 | T01、T14、`tests/backup.sh` |
| F10、F12–F14 | 压测脚本掩盖失败；没带业务编号；漏收与重复可能相抵 | 重写脚本，逐个接收者核对，并与数据库行数对照 | [性能报告](performance.md) |

F02 的重复投递在运行中的旧构建上复现过，修复后不再出现。

## 第三次审查

复查上面 17 项的修复，并检查新代码的权限：没有阻断，没有发现越权；16 项确认修好，F02 部分修好，另有 8 项发现，重要 2、一般 6。返工一轮后通过。

| 编号 | 问题 | 处理 |
| --- | --- | --- |
| N01 重要 | 私聊重建后重发旧的编辑稿，会改掉新会话里的另一条消息，或双方都看不到 | 换到新会话时去掉旧序号，按普通消息发送；`tests/chat-instance.mjs` 在浏览器中验证 |
| N04 重要 | 恢复中途中断后，再次恢复会失败 | 记录中断标记，另存现场后可重新恢复；`tests/backup.sh` 覆盖三个中断位置 |
| N02、N03 | 新消息被误标为原会话已删除；连续重发只发出第一条 | 已修，有单元测试 |
| N05 | 首次加入失败后，空会话不回收 | 已修，有单元测试 |
| N06 | 三处标识核对没有测试 | 已补 |
| N07 | 集群中删除私聊时，同一账号另一台设备的离开请求偶尔没有应答 | 以前就有，不影响消息，写入 [保留的限制](../docs/changes.md) |
| N08 | T11 的中断时间写法不准确 | 已改写 |

最后一轮修复只做了代码复核和全套验收，没有再做一次完整审查。

## 未实测

- 在真实 Windows 上双击 `.cmd`。脚本只在 Linux 容器的 PowerShell 7 中运行过。
- 多台物理机、数据库故障切换、公网环境。
- 启用离线推送（FCM）后的热门群性能。
- Firefox 与 Safari。

截图：[群聊](evidence/m3/group.png)、[待确认](evidence/m3/unconfirmed.png)、[断线补齐](evidence/m3/reconnected.png)、[文件续传](shots/upload-reselect.png)、[监控](shots/monitoring.png)。
