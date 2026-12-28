# 部署说明

## 集群升级与回滚

**首次从 aa95478、05d8853 等无握手版本升级，必须整组停机。** 可一次升到桥接版 N（054cbb9，MySQL 119），也可停机迁移到 120 后直接部署当前产品 N+1（7a51e37）。只有[已验证的 Kubernetes 三节点](#kubernetes-跨版本滚动)在明确开启兼容窗口后才支持 N 与 N+1 双向逐台替换。换环时仍可能短暂拒写，客户端须保留发送编号重试。[实测中断与恢复](../reports/rolling.md)。

Compose、跳级、关闭兼容窗口、协议或库不兼容、未经验证的版本组合均按整组停机处理。旧版本之间没有协商保护，混入不同线格式可能导致崩溃。先停入口和通知进程，再按以下顺序操作。

1. 停掉全部节点（`scripts/lab.sh cluster down`，数据卷保留）。
2. 配套备份数据库和上传卷，需要时升级库结构（`scripts/lab.sh cluster upgrade` 会先备份再升级）。
3. 确认所有节点使用同一个镜像，再一起启动。

一般回滚须先恢复升级前的配套备份。120 退到桥接版保留库版本 120。退到严格要求 119 的旧版，见[数据库回退](#数据库回退)。119 退到 118 可按[通知回退](#补投与回退)保留新增消息。

MySQL 删除日志按 `delid` 整组返回，最后一组可能超过分页行数。网页看到 `meta.del.complete=true` 后从下一编号继续，旧服务端仍重读最后一组。

新网页的私聊发送要求 MySQL。实例标识直接取自 MySQL `topics.id` 和 `createdat`，当前库版本为 120。先统一升级全部节点，再刷新网页。旧网页仍能发消息，但不能防止跨会话重试。新网页会保留旧版私聊待发，等待用户确认，群聊照常重试。

### 配套备份与恢复

在仓库根目录运行以下命令。Windows 把 `scripts/lab.sh` 换为 `powershell -ExecutionPolicy Bypass -File scripts\windows\lab.ps1`。集群用 `cluster` 替换 `mod`。迁移时使用同版本源码和配置，只恢复可信来源的备份。

1. `scripts/lab.sh mod backup` 停止聊天写入，生成包含库版本、SQL、上传卷（含分片）及 SHA-256 清单的目录。整份复制并妥善保管，备份后用 `up` 恢复服务。
2. `scripts/lab.sh mod verify .run/backup-…` 校验目录。可在新机器、空卷上执行。
3. `scripts/lab.sh mod restore .run/backup-…` 先校验，再停机另存当前数据，然后替换数据库和全部上传文件。恢复后启动与备份匹配的程序。若中途出错，保持停机，排除故障后重跑原命令或用中断前的完整备份恢复。再次恢复时脚本会另存中断现场，排除临时解包目录。标为 `partial` 的目录仅供排查，不能通过 `verify` 或 `restore`。现场保存失败时不会继续覆盖数据。请预留备份和临时解包空间。
4. 旧版单独的 `.sql` 只检查导出结束标记，只替换数据库，须自行保留当时的文件卷。不能找回已被清理的附件。

在有完整 Git 标签的干净克隆运行 `tests/m6-upgrade.sh` 可演练回退、空卷还原及从源码重建，需 Docker、Bash、curl、Node 24，默认使用空项目 `im-drill` 及端口 6290。

分片上传的限制都是**节点级**：每节点同时接收 32 片，每账号 4 片，每片须在约 94 秒内传完，所以上行网速要在约 45 KB/s 以上（网页发现并行太慢时会改为一次传一片）。每账号未完成上传合计 256 MiB、8 个（全局，记在数据库）；超出时先让出 10 分钟没有动静的旧上传。

## 集群仅支持 MySQL

删除编号在事务内分配、提交结果不明时加锁读取、历史回复边读边限额，这些只在 MySQL 适配器中实现。PostgreSQL、MongoDB、RethinkDB 只能用于单机。

## 私聊通知与 Kafka

默认关闭。单机和普通集群不需要 Kafka，MySQL 升到 119 后仍可使用原推送。118→119 新建 `notify_outbox`、`notify_tasks`，给 `messages` 加默认 0 的 `notifyroute`。升级只用 `ALGORITHM=INSTANT`，不支持时停止，不重建旧表。中断后可重跑升级。备份、校验和恢复包含两张表和路由列，不含 Kafka 日志。

在 Linux 干净克隆中执行 `python3 -B bench/notifications.py quick`，需要 Git、Docker Compose、Python 3.11 和 Node 24。它在 6530–6533 建一次性三节点项目，用内部测试接收器验证 Kafka 暂停、恢复、重复提交、广播和角标，写入 `.run/` 后清理项目。只在 `faultinject` 构建提供接收器和故障控制，不要部署这种镜像。

### 启用

1. 先停入口与全部节点，备份并升级。为整个运维会话显式设置 `PROJECT`、`IMAGE`、`HTTP_PORT` 和 `PORT0/1/2`。集群每次执行 `scripts/lab.sh` 时都保留相同的项目名和叠加文件。用 `NOTIFY_KAFKA=1` 加载 [通知叠加文件](compose.notify.yml)。`ONCEWIRE_NOTIFY_MODE` 可设 `off` 或 `kafka`，加载叠加文件后默认 `kafka`。节点读启动配置，修改后统一重建。
2. `ONCEWIRE_NOTIFY_BROKERS` 只收逗号分隔的主机与端口，禁止带凭据。使用专用 Kafka 和固定六分区主题 `oncewire-notifications-v1`。默认叠加文件是内网明文单节点 KRaft，副本数 1。服务端不映射端口，RPC 使用原集群网专用别名。不要跨无信任边界传输。Kafka 保留 24 小时，每分区 512 MiB，任一阈值先到都可能淘汰旧段。通知有效期 `ONCEWIRE_NOTIFY_TTL` 默认 `6h`，允许 1 秒至不足 24 小时的整秒值，调整时检查数据量和磁盘余量。
3. `notify` 单独消费及发送，`NOTIFY_CONF` 指向单机格式配置，须与聊天服务使用同一库和 UID 设置。正常构建需配置已启用、非演练的 FCM，凭据文件只读挂载。叠加文件只提供内部网络，访问外部服务商需另配受控出口。此处未验证外部受理。两个实例用不同的 `ONCEWIRE_NOTIFY_SLOT`（0 或 1）。旧适配器继续处理群聊、频道、通话、替换、已读和订阅。在没有消费者或服务商配置时不要切流。
4. `scripts/lab.sh cluster up` 后运行 `scripts/check-notify.sh`。命令比较三节点生效模式、有效期和目标摘要，节点不可读或有差异均失败。核查消费者的内网 6061 端口 `/metrics`、待发积压与接收端，再放开入口。混配时事务提交节点决定该消息的路由。恢复广播遵循已存路由，跨路径到达时间可能相反。

### 发送与故障处理

`ONCEWIRE_NOTIFY_CONCURRENCY` 只配置消费进程，允许 1–64 的整数，默认 64，修改后重建 `notify`。通过内部 `tinode_notify{kind="send_concurrency"}` 核实生效值。按空位滚动领取，单请求超时 2 秒，从领取前开始给发送阶段最多 23 秒，租约 30 秒。进程复用一个 FCM 客户端，可在协商 HTTP/2 后复用连接。提高并发时同时检查数据库、外部配额和实际往返时间。

[单进程容量实测](../reports/notification-recovery.md#发送容量)使用内部测试接收器。已有积压时，默认并发在接收器耗时 120 和 240 毫秒下分别受理约 448 和 241 条/秒。可用 `python3 -B bench/notifications.py throughput` 重测。此处每条只需发给一台设备，多个目标会消耗更多发送容量。每秒 600 条消息下仍有确认长尾和积压，不能据此承诺线上容量。

按 [FCM 错误码](https://firebase.google.com/docs/cloud-messaging/error-codes)区分设备和服务故障。

- `UNREGISTERED` 只删除仍属于原账号且令牌与发出时逐字节相同的登记，任务记 `skipped/unregistered`。清理写入失败会重试。令牌替换或转给别人后保留新登记。
- `SENDER_ID_MISMATCH`、`INVALID_ARGUMENT`、FCM 发送接口无细分码的 400 和本地无法生成的请求直接失败。只凭 404 不删除设备。
- 其余 401、403 以及 `THIRD_PARTY_AUTH_ERROR`、`THIRD_PARTY_PERMISSION_DENIED` 记 `retry/provider_auth`。OAuth 令牌刷新接口拒绝授权时，400、401、403 也归入此类，遵守 `Retry-After`。若 `sum(increase(tinode_notify_total{result="provider_auth"}[5m])) > 0`，立即检查服务账号、项目权限和 APNs 或 Web Push 凭据。修好后继续处理有效期内任务。该计数按尝试次数累计，过期后任务记为跳过。
- 临时错误和网络故障退避重试。无法识别的响应记 `unknown`，重试到事件过期，避免把服务配置错误或新错误码当成不可恢复的设备故障。连续 3 次临时故障后每进程每秒至多放行 10 次探测，已在途的请求仍可返回。

### 补投与回退

用数据库 UTC 时间点限定补投范围，例如 `scripts/requeue-notify.sh 2026-12-27T00:00:00Z`。只重置截止时间前已发布、未建任务、未取消且仍有效的事件，每批 500 条。仅在确认 Kafka 卷丢失或留存不足时使用。已建任务继续按数据库状态发送。恢复旧备份后须先隔离备份时间点之后的 Kafka 数据，再核对任务和接收记录，外部已受理的请求可能重复。

先暂停入口及已有长连接的发信，等在途写入结束，保留转发器和消费者排空。用以下 SQL 核对每个阶段，记录查询时间和结果。

```sql
SELECT COUNT(*) AS open_events,
       SUM(publishedat IS NULL) AS unpublished,
       SUM(publishedat IS NOT NULL AND plannedat IS NULL) AS unplanned
FROM notify_outbox WHERE purgeat IS NULL;
SELECT state,reason,COUNT(*) FROM notify_tasks GROUP BY state,reason;
SELECT COUNT(*) FROM messages WHERE notifyroute=2;
```

仍有任务时继续等待或经业务决定取消。取消前停全部节点和消费者，等发送租约结束，核对不明受理。只处理选定范围的未结任务和事件，保留受理记录。[回退演练](../tests/notify-rollback.sh)示范了只取消未建任务的情形。路由 2、已过期、已取消的事件不会再通知，用户仍可补拉消息。直接停后台会冻结待办，重开时先按有效期复查。关闭生产开关本身不会停止仍在运行的消费者。

确认未结为零后停全部进程，设置 `ONCEWIRE_NOTIFY_MODE=off` 并重建聊天节点，或移除叠加文件，重新核对后恢复入口。119 的表可保留。若要运行严格检查 118 的旧程序，先做完整备份，确认没有混合版本或在途任务，在停机库执行 ``UPDATE kvmeta SET value='118' WHERE `key`='version' AND value='119'``。旧程序忽略新表和默认列。再次启用前重新升级。[通知实验报告](../reports/notification-recovery.md)列出失败窗口、容量与告警。

## Kubernetes 同版本替换

这是单台 Linux amd64 主机的实验环境。需要 rootless Docker、cgroup v2、Git、curl、Python 3.11、Node 24 和 Playwright 1.56.1 的 Chromium。kind 节点会用特权容器。首次运行从官方发布页下载 kind 与 kubectl，核对预置 SHA-256，放进 `~/.local/toolchains/`。需要已提交的源码和镜像构建依赖。不要在有未提交产品改动时用它判断修改效果。

在仓库根目录运行 `deploy/k8s/lab.sh run`，创建一次性集群，部署，核实入口的构建号，运行浏览器及协议对账，最后删除集群和本次创建的镜像。**删除集群会删除实验数据。** 要保留数据或分步观察，使用下列命令。全过程只在 127.0.0.1 开放 6550（API）和 6551（入口），kubeconfig、缓存和结果写入 `.run/k8s/`。

```sh
deploy/k8s/lab.sh create
deploy/k8s/lab.sh deploy
deploy/k8s/lab.sh check
deploy/k8s/lab.sh quick
deploy/k8s/lab.sh kubectl get pods
```

- 本地按提交构建，直接导入 kind。每次 `deploy` 先将入口和三个副本缩到零，全部退出后才改模板。每个逻辑身份 `tinode-0` 至 `tinode-2` 独占一个单副本 OnDelete StatefulSet，Pod 名为 `tinode-0-0` 至 `tinode-2-0`。三个节点并行启动，RPC 只监听 Pod 内的 12000，通过 Headless Service 解析对端，未就绪也发布地址。普通 Service 只发布就绪后端。PDB 允许驱逐一个，直接删除 Pod 时仍须自行逐步验证。更改一个模板只影响对应节点，禁止同时改三个模板。
- 单个 MySQL 8.4 实例用独立卷。初始化 Job 只在初次部署执行，不重置数据库。配置从现有样例生成，随机库口令只进 Secret，开关和 Nginx 配置进 ConfigMap。三个副本挂载同一 RWO 上传卷，只能验证同一主机上的跨 Pod 访问。入口的首选节点 Cookie 和上游地址响应头仅供实验定位。
- `ONCEWIRE_PROBES=1` 在内部 6061 提供 `/startup`、`/live`、`/ready`。启动等业务监听成功，存活只要求本进程响应。就绪每秒检查一次多数、租约与限时 450 毫秒的数据库探测，最近一次成功距今不足 4 秒才接流量，排空立即摘流。写请求仍实时校验租约。数据库整体暂停会让所有后端摘流，此时没有可用的替代节点，入口会报错。Redis 和 Kafka 不参与探针。
- `ONCEWIRE_DRAIN=1` 开启分段退出。收到 TERM 先摘流，拒绝新握手，2 秒内仍接普通 HTTP。接下来 HTTP 最多等 28 秒，分片超时按原上传编号查缺补传，合并仍受原租约保护。各 WebSocket 独立停止接收，等待自己的回复写完后按序发 205，单条连接最多等 10 秒，开始时间错开至多 1.5 秒。此时仍为其它节点服务。最后才停止接受归属请求，最多等 2.2 秒让在途回复到达代理，停话题、RPC 和心跳的总上限为 3 秒。Pod 宽限期为 45 秒。
- 同一开关还让存活节点在换环时暂缓 WebSocket 升级。每个进程最多等 128 个请求，每 10 毫秒复查本机隔离状态。客户端取消或节点开始排空就结束等待。排空、收不到多数节点近期心跳、名额已满或等满 2.5 秒仍隔离时返回 503。入口只对 GET 和握手重选，最多尝试三个后端，极端情况下等待合计可多 7.5 秒，另计连接和网络耗时。写请求不重放。
- **换环可能让全集群短暂拒写。** 即使用户和话题都在存活节点，换环后仍需等同一归属表获得稳定多数。握手等待不放宽写入保护。替换下一节点前须确认会话恢复，不能只看就绪状态。
- 两个开关默认均关闭。默认退出时，本机 HTTP 最多等 2 秒，期间仍服务其他节点转来的请求，停 Hub 前才关闭归属准入。关闭后仍保留集群停机期间的所有权保护。恢复默认退出可运行 `deploy/k8s/lab.sh deploy off`，这会整组停机重建并切到 TCP 对照探针。只想关闭排空时，可将 `switches` 的 `ONCEWIRE_DRAIN` 改为 `"0"`，保持镜像版本不变，确认其余两节点就绪后逐个重建并等业务恢复。诊断用 `deploy trace` 另开 `ONCEWIRE_RECOVERY_TRACE=1`，只在隔离环境记录成员变化、可写状态和保存序号。

## Kubernetes 跨版本滚动

沿用上面的单机实验集群，保留完整 Git 历史、同一工作树和本地镜像。除首次切换外，不要在滚动中运行 `deploy`，它会整组停机。空集群从 `deploy/k8s/lab.sh create` 开始，直接 `deploy/k8s/lab.sh deploy bridge`。已有旧集群先按[带数据退回 Compose](#带数据退回-compose)第一步停写并备份，保留副本。可选两条路径。

- 在库 119 上运行 `deploy/k8s/lab.sh deploy bridge`。确认三个节点和入口均正常，核对旧数据。此时还可以整组停机换回 `deploy legacy`。
- 直接部署 N+1 时，在停写和备份后依次运行 `deploy/k8s/lab.sh roll prepare`、`deploy/k8s/lab.sh roll expand-offline`、`deploy/k8s/lab.sh deploy next`。仅适用已有的 119 库。更老的库先按原有迁移顺序升级。

下列命令在仓库根目录运行。控制脚本只调用 Python 标准库、本地容器工具、kubectl 和数据库，无需浏览器、聊天账号或测试数据。

```sh
deploy/k8s/lab.sh roll prepare
deploy/k8s/lab.sh roll status
deploy/k8s/lab.sh roll up --step
deploy/k8s/lab.sh roll resume --step
deploy/k8s/lab.sh roll resume
```

1. `prepare` 从已提交源码生成并导入两个镜像。脚本只接受登记构建，核对本机索引、平台清单、运行时配置摘要和实际容器。预检要求三个节点同版、同窗口、就绪且可写、归属表一致、六个方向的连接和租约均稳定。验证库版本、兼容下限及上次发布已结束。每次变更前先在线备份。升级从 119 开始时再单独运行一次迁移 Job。
2. `up` 从 N 升到 N+1，`down` 从 N+1 退到 N，两者要求窗口下限 F=1。默认顺序为 0、1、2，加 `--step` 在一步通过后停下。只改当前身份的模板，核对资源版本后以原 UID 为条件删除 Pod。其它节点意外重建时仍使用各自模板。监测到其它节点同时变化或失去就绪便停止。
3. 每步等新 UID、零重启、就绪、构建与摘要正确、三成员同一张表且可写、双向协议及连接稳定，协议 2 的两端还要互报启动库版本 120。最多等待 90 秒，含连续观察 10 秒。每步结束再核对库版本。建议逐步核实真实会话恢复后才继续。另有带浏览器对账的实验命令 `deploy/k8s/lab.sh roll-quick`，在已准备的 bridge 或 next 集群上完成一次正向或反向替换。
4. 任一步失败保留现状。用 `deploy/k8s/lab.sh roll status` 看最新记录、已过步骤、各节点模板和实际镜像、F、UID 与重启次数。`install` 和 `undo` 中的 step 为正在操作的编号，`observed` 和 `restored` 为仍在目标版本的节点数。排除故障后运行 `deploy/k8s/lab.sh roll resume`，或 `deploy/k8s/lab.sh roll rollback` 按逆序撤销未完成的变更。两者都可加 `--step`。恢复时重新核对现场，已换好的节点只观察。数据库不可用时等它恢复。混跑限 30 分钟，超时只允许回退，脚本退出后没有后台进程代为回退。完成后要整批退版用 `down`。
5. N+1 全部稳定且已过回退期，才可运行 `deploy/k8s/lab.sh roll raise`，同一构建逐台将 F 从 1 提到 2，之后 N 无法加入。退版先用 `deploy/k8s/lab.sh roll lower` 将全体 F 降回 1，再 `down`。变更窗口期间禁止换构建。不要手改模板或并行发布。

`ONCEWIRE_ROLLING_FLOOR` 默认留空，要求协议号和构建号均相同。开发版缺少构建号会告警，多个 `undef` 无法区分，禁止用于发布。正数 F 仅用于启用故障转移的三节点。两端当前协议须同时处于双方的 [F,F+1]，取较小者作为连接协议，且不得低于任一端声明的最低版本。只允许两个相邻版本。内部 6061 的 `/cluster` 显示连接、拒绝原因和可写状态。拒绝时查看 `tinode_cluster_handshake_rejections_total` 与限频日志，修正构建或窗口后等自动重连。没有握手的老程序只报 legacy，无法获知其构建号。

启用 Kafka 和 Redis 的实验从 `deploy bridge-all` 开始。沿用同一 Redis、Kafka、MySQL 和额度配置。升级时先扩库、更新 notify 消费进程，再动聊天节点。回退先恢复聊天节点，最后退 notify。不要改事件格式、分片数、消费者组、限流键或重置偏移。收缩或停用通知先按[补投与回退](#补投与回退)清理积压。

### 数据库回退

- `roll backup` 在 `.run/k8s/online-*` 保存单事务 SQL 和随后打包的上传卷。从快照还原文件引用清单，校验每个已完成文件和在传分片的路径、大小及可用的 SHA-256。普通整传没有库内摘要。多出的文件可以保留，缺文件或校验错误最多重试三次，失败即停止。校验清单和备份须一同另存并限制访问。恢复使用空卷并核实旧消息、附件与新写入。
- 119→120 只增加 `cluster_rollouts`（保留最近 256 条步骤，无会话或消息内容），在 `kvmeta` 声明 `min_adapter=119`。聊天节点启动不执行迁移。MySQL DDL 独立提交，不能随事务回滚。Job 加库级命名锁，建表并核对结构，再在事务内发布下限和库版本。中断后先检查 Job、库版本和进度。仍为 119 时可重跑原命令，已为 120 则按最新进度继续。已有错表须先人工排查。
- N 接受 119 或下限为 119 的 120。N+1 要求 120 且下限有效。N 读写和去重沿用原表，普通初始化和升级命令不会将 120 写回 119。若必须回到 aa95478，确认没有未完成发布，停止所有写入，备份两卷并核对 120 和下限 119，仅在停机库执行 ``UPDATE kvmeta SET value='119' WHERE `key`='version' AND value='120'``，确认只更新一行。保留新增表和下限。一起启动旧版，核对历史、去重、续写和删除。再次升级按上文重跑扩展。
- 本版没有收缩命令。删列、改变原有含义或抬高 `min_adapter` 必须另发迁移，前提是已核实所有聊天和消费节点都是新版、窗口已提高、回退期已结束且有新备份。F 的调整不改数据库下限。

[协议改动规则](protocol.md)列出每种 RPC 的约束和固定编码测试。

### 带数据退回 Compose

1. 若开了可选的通知组件，先按[补投与回退](#补投与回退)处理未完成通知。运行 `deploy/k8s/lab.sh backup` 停写并导出库版本、SQL、上传卷和校验清单。另存输出目录，限制访问。集群仍保留，聊天已停止。
2. 选用同一版本、相同密钥与配置的独立 Compose 项目。确认目标项目与端口空闲，设置下列变量，将 `SNAP` 换成上一步的目录。恢复会另存并替换目标项目数据。

   ```sh
   export PROJECT=im-dev-restore IMAGE=im-dev:restore
   export HTTP_PORT=6560 PORT0=6561 PORT1=6562 PORT2=6563
   scripts/lab.sh cluster verify "$SNAP"
   scripts/lab.sh cluster restore "$SNAP"
   scripts/lab.sh cluster up
   ```

3. 核对消息、附件和构建号后再运行 `deploy/k8s/lab.sh clean`。清理只针对当前工作树登记的实验集群和镜像，保留导出目录及测量结果。实验场景、失败样本与边界见[长连接恢复报告](../reports/k8s-recovery.md)。


## 节点主动退出

节点失去多数派后恢复时，会先卸载本节点承载的全部话题。若 30 秒内仍有话题无法停止（通常是数据库无响应），进程以非零状态退出，由其他节点接管。因此集群节点必须配置自动重启（`restart: on-failure`）。退出前会先查询数据库：数据库不可用时重启也无法启动，节点继续拒绝服务，每 30 秒再判断一次。

`on-failure` 不覆盖宿主机或 Docker 服务重启，此时须手动执行 `scripts/lab.sh cluster up`。

## 历史回复的内存限额

| 限额 | 数值 | 超出时 |
| --- | --- | --- |
| 每个连接未完成的历史请求 | 8 个 | 该请求返回 503，可重试 |
| 每个连接待发的历史回复 | 32 MB（仅有一份回复时放宽到 64 MB） | 503，可重试 |
| 单份历史回复 | 64 MB | 413，须减小每页条数 |
| 每个节点待发的历史回复 | 96 MB，另留 32 MB 给待发不超过 1 MB 的连接 | 503，可重试 |

限额挡住新请求时，若某个连接待发超过 1 MB，且连续 10 秒没有收下 128 KB，会断开该连接。网速慢但一直在接收的连接不受影响。

节点内存建议不低于 384 MB，并把 `GOMEMLIMIT` 设为容器上限的 80% 左右。

## 慢连接

每个连接最多积压 512 条待发消息。满了就断开整条连接，客户端重连后按缺口补齐。日志记录一行 `session: disconnecting a slow client`，含原因和队列长度，并计入 `tinode_slow_client_disconnects_total{reason}`：

| reason | 含义 |
| --- | --- |
| `queue_full` | 待发消息超过上限 |
| `write_timeout` | 单次写入 10 秒没有进展 |
| `history_stall` | 占用历史回复限额却长时间不收 |

网络缓冲会先吸收一部分数据（本机经 Docker 转发时约 20 MB），所以慢连接不会一停止读取就被断开。

## 同群小批提交

单机 [tinode.conf](tinode.conf) 和三节点 [tinode-cluster.conf](tinode-cluster.conf) 都把 MySQL 的 `store_config.adapters.mysql.group_batch_size` 设为 **8**，表示每次事务最多处理 8 条请求。可设 2–16。代码中省略该项仍为 1，设为 0 或 1 也逐条提交。负数、超过 16 或开启合批却没有正的 `sql_timeout` 时启动报错。

**回退**时将此项改为 1 并重启服务，无需改表。集群按[整组停机步骤](#集群升级与回滚)操作，所有节点使用相同配置。

会话主节点只取已经排队的普通群文字，合计最多 64 KiB（按各条 `pub` 的 JSON 长度相加），不等新消息。正文必须是字符串，消息头只含有效的 `x-im-cmid`。私聊、频道、系统会话、代发、附件、编辑、通话和旧格式均走单条路径。排队的成员和权限变更、删除等控制请求会阻止继续合批。

每条分别检查权限和过载。整批锁一次会话行，逐条查重和写入，末尾更新一次会话序号。提交后按原顺序逐条答复和推送。提交结果不明时，用一个新连接在同一个加锁事务里逐条核实。收到 500 或没收到确认时，仍用原业务编号重试。

启用合批后，批内写入和重试共用一次事务的时限（`sql_timeout` 的 1.5 倍，取整秒），核实另用一个 `sql_timeout`。部署样例为 15 秒和 10 秒。消息事务在同一连接上执行，提交和回滚只用剩余时间，失败时丢弃连接。合批不改连接池上限或 DSN 中的读写时限。建库、升级和其他事务沿用各自的时限。备份恢复使用独立的 MySQL 命令。

## 限速与过载保护

账号额度和数据库过载保护分开计算。`limits` 中的数值省略时用默认值，写 0 关闭相应限制。账号速率或突发量为 0 时不创建连接池，也不访问 Redis。

| 配置 | 默认 | 含义 |
| --- | --- | --- |
| `user_msg_rate` | 10 | 每个账号每秒可发的消息数，所有连接和会话合计 |
| `user_msg_burst` | 30 | 允许的突发条数 |
| `max_inflight_saves` | 24 | 同时写库的事务数上限 |
| `save_latency_high_ms` | 500 | 最近 3 秒每次写库平均耗时的上限（毫秒） |
| 环境变量 `ONCEWIRE_RATE_MODE` | `local` | `local` 按接入节点计算，`redis` 严格共享额度 |
| 环境变量 `ONCEWIRE_RATE_REDIS_ADDR` | 空 | 共享模式必填 `主机:端口`，叠加配置为 `redis:6379`，禁止包含凭据 |
| 环境变量 `ONCEWIRE_RATE_REDIS_PASSWORD` | 空 | 可选 Redis 口令，由部署环境提供，三节点和 Redis 一致 |

**接入节点在转发和入队前检查发送账号。** 使用服务端验证的发送身份，代发计入被代发账号。每次发送请求都检查，包括编辑、发起通话和同一业务编号重试。一次放行消耗一份额度，随后排队或写库失败也不退还。MySQL 仍按业务编号查重。

| 模式 | 同一账号同时连三个节点，使用默认额度 | 额度服务故障时 |
| --- | --- | --- |
| 本地（默认） | 各节点每秒 10 条、突发 30 条，合计每秒 30 条、突发 90 条 | 无需 Redis。每节点最多记录约 13 万个活跃账号，分片满时新账号暂不限速 |
| Redis | 三节点合计每秒 10 条、突发 30 条 | 无法核实就拒绝发送，返回 503，不自动切本地。已建立连接、历史和已读不依赖 Redis |

额度不足返回 429 和 `what=rate`。无法核实返回 503 和 `what=rate_unavailable`，随机等待 1000–3000 毫秒。两者都带毫秒数 `retry_after`，未入队、未保存、不占序号。Redis 应答丢失时可能已扣过一次，服务器不会为该请求再次扣减。网页保持原业务编号，按顺序逐条重试，等待两分钟后留给用户手动重发。连接中断时消息是否保存仍然未知，按原有的退避和查重流程处理。

每个节点最多 16 条 Redis 连接。等待池中空位、建立连接、认证和执行脚本共用 50 毫秒时限。等待期间，同一客户端连接上的后续请求也会被阻塞。同一节点的后端请求连续失败至少 3 次，且首末两次失败相隔至少 200 毫秒，才开启熔断，快速拒绝新发送。500 毫秒后仅允许一次发送探测，后端仍失败就立即再熔断 500 毫秒。成功回应（包括额度不足的 429）清空失败记录。池等待超时单独计数，不增加也不清空后端失败记录。

**开启共享额度**。以下命令在仓库根目录用 Bash 运行。先由部署环境注入可选的 `ONCEWIRE_RATE_REDIS_PASSWORD`。口令会出现在容器环境里，限制 Docker 管理权限，不要公开完整的 Compose 展开配置。保留项目名和数据卷，三个节点一同停止再启动。

```sh
scripts/lab.sh cluster down
export RATE_REDIS=1
scripts/lab.sh cluster up
scripts/check-rate.sh
```

`RATE_REDIS=1` 为集群叠加 [compose.redis.yml](compose.redis.yml)，单机和默认集群保持原配置。三个聊天节点与 Redis 共用独立内部网络，Redis 不映射宿主机端口。节点在两张网都有地址，叠加文件用临时配置把样例中的 `tinode-0:12000` 等 RPC 地址改为只在原网络解析的 `rpc-0:12000` 等别名。自定义配置也须让 RPC 地址唯一。

`scripts/check-rate.sh` 读取三个运行中节点的模式、速率、突发和目标地址摘要。输出不一致时退出码为 1，无法读取时也会失败。相同地址仍须指向同一实例。混用本地与共享模式时各本地桶叠加共享桶，设置不同速率或不同 Redis 也不能保证全局上限。

镜像固定为 `redis:7.4.12-alpine`（[RSALv2 或 SSPLv1](https://redis.io/legal/licenses/)），容器上限 192 MiB，Redis 上限 64 MiB。使用 `noeviction`，满时拒绝写入，避免淘汰桶后重新发放整桶额度。独立卷保存 AOF，每秒刷盘，正常停启保留未过期的桶。崩溃可能丢失最近写入，丢桶或时钟前跳每次每账号最多额外放行一个突发量。额度数据不用于恢复聊天记录。

**回退**时先运行 `RATE_REDIS=1 scripts/lab.sh cluster down`，再 `unset RATE_REDIS` 并运行 `scripts/lab.sh cluster up`、`scripts/check-rate.sh`。切回后全局上限不再适用。故障边界和实测见[共享额度报告](../reports/global-rate-limit.md)。

批量导入或压测时，单个账号会受此限制，可用 `MSG_RATE=0 scripts/lab.sh mod up` 临时关闭，再次执行不带变量的命令即恢复。

**过载保护在写库的节点执行**，即会话所在的主节点。任一信号连续两次（每 0.5 秒检查一次）超过上限就开始收紧，不再超限就逐步放开：两个信号都低于上限的一半时约 10 秒完全恢复，处在一半到上限之间时约 50 秒。数据库能力持续不足时，拒绝比例会来回波动。先拒绝大批历史（一次 100 条及以上）和搜索，再按比例拒绝新消息，最多拒绝九成。订阅、已读上报、小缺口补拉不会被拒绝；已开始写入的消息不会被打断。拒绝时返回 503，带 `what=overload` 和随机的 `retry_after`。

一批按一次写库计并发数和耗时，耗时含重试与核实。最近 3 秒内交给数据库的消息（含未完成的）不足 5 条时，不按耗时判断。一个含 16 条请求的事务已超过这个门槛，若长期没有返回，其耗时会随每次检查增加。只有几条消息在等时，客户端仍可能等到数据库超时才得到错误。

默认值依据单机实测（3 核共用机器，MySQL 8.4，20 个会话、100 个账号）：

| 每秒写入 | 写库平均耗时 | 平均同时写入 | 确认 P99 |
| --- | --- | --- | --- |
| 80 | 4.4 ms | 0.4 | 13 ms |
| 300 | 5.1 ms | 1.5 | 26 ms |
| 600 | 6.4 ms | 3.9 | 26 ms |
| 900 | 9.1 ms | 8.2 | 59 ms |

24 约为 900 条/秒时的 3 倍，且低于数据库连接池的 32；500 毫秒约为平均耗时的 50 倍，只在数据库明显异常时触发。换更慢或更快的数据库后应重新测量。

## 指标与监控

`metrics_listen` 是独立的监听地址，只提供 `GET /metrics`，为空则不启用。容器内监听 `:6061`，Compose 不发布这个端口。对外端口不提供 `/debug/vars` 等调试页面，不要在配置里加回 `expvar`。

常规指标 `tinode_message_batch_size` 按一次写库实际提交给适配器的请求数分桶（1–16），含单条和重试编号，不计被准入检查拒绝的请求。`tinode_message_save_seconds` 每次写库计一次耗时。两者都包含所有会话。

排查发送拥堵时，在配置顶层加 `"publish_metrics": true` 并重启。默认关闭，删掉该项再重启即可回退。两组指标的标签取值固定。

- `tinode_publish_503_total{reason}` 只数发送请求的 503 回复。群入口排满为 `queue_full`，写库保护主动拒绝为 `overload`，无法核实额度为 `rate_unavailable`，其余为 `other`。
- `tinode_publish_stage_seconds{stage}` 是直方图。会话主节点从投递到开始处理为 `topic_queue`（每条一次），开始处理到返回为 `service`（每批或每条单独处理的消息一次）。各节点向连接队列分发一条消息为 `broadcast`，不含随后写网络的时间。MySQL 每次尝试单独计时，`db_conn` 是取连接（含可能的新建连接），`db_begin` 是开启事务，`db_lock` 是整条 `SELECT … FOR UPDATE` 到读完结果的时间，含执行、往返和可能的锁等待。`db_write` 从锁定读取完成到准备提交，含查重。`db_commit` 是提交调用。提前退出的尝试只记已走完的段。

账号指标始终采集。准入和首次入队分别看 `tinode_rate_admitted_total` 和 `tinode_publish_enqueued_total`，写入成功看 `tinode_messages_saved_total{result="success"}`，查重另计。429 看 `tinode_throttled_total{kind="rate"}`。`tinode_rate_unavailable_total{reason}` 分为池等待超时 `pool_wait`、后端超时 `timeout`、其余后端错误 `backend` 和熔断快拒 `circuit`。其合计与发送 503 中的 `rate_unavailable` 是同一批请求。`tinode_rate_redis_seconds` 记录 Redis 往返耗时，含建连、认证和脚本缓存未命中时的额外往返，排除池等待与熔断快拒。

直接查看：

```
scripts/lab.sh mod compose exec -T tinode wget -qO- http://127.0.0.1:6061/metrics
```

Prometheus 与 Grafana 叠加在已启动的单机或集群上（`mod` 可换成 `cluster`）：

```
export GRAFANA_PASSWORD=<自己设置的强口令>
chmod -R a+rX deploy/monitoring
scripts/lab.sh mod compose -f deploy/compose.monitoring.yml up -d
```

- 端口只绑 `127.0.0.1`：Grafana 默认 3000，Prometheus 默认 9090，可用 `GRAFANA_PORT`、`PROM_PORT` 修改。
- 不设置 `GRAFANA_PASSWORD` 不会启动。账号为 `admin`，口令在首次启动时写入数据卷，之后改变量无效。
- 登录后首页即为面板“聊天服务运行状况”。
- `lab.sh … up` 会移除监控容器，重新执行上面的命令即可。停止时用同一命令，把 `up -d` 换成 `down`（聊天服务一并停止，数据卷保留）。

## 追踪一次发送

`trace_publish` 是采样比例，0 到 1，默认 0（关闭）。改配置后重启全部节点。日志中每个事件一行：

```
trace id=<追踪号> ms=<距接入的毫秒数> node=<节点> event=received|forwarded|saved|duplicate|rejected|broadcast|acked …
```

追踪号是随机的，与账号、消息无关；追踪行不含正文、账号和会话。但完整日志中，紧邻的请求行带有账号，可以据此对上。向外提供时只给用下面命令筛出的追踪行。拼出一次发送的全过程，把 `ID` 换成追踪号：

```
scripts/lab.sh cluster compose logs --no-log-prefix tinode-0 tinode-1 tinode-2 | grep -o 'trace id=ID .*' | sort
```

`ms` 用各节点自己的时钟减去接入时刻，跨机器时会带上时钟偏差，先后顺序可能因此颠倒。

### 独立验收与压测

- `tests/t01.sh` 在空项目 `im-t01`（6296）构建和重启，按会话、序号、发送人及正文核对消息，并运行网页验收。T04 在产品源码和构建脚本干净时运行 `scripts/lab.sh fault up`，构建号为 `im-完整提交号-fault`，与普通镜像分开。
- `bench/all.sh [base mod before cluster]` 默认交替测原版、改造版旧格式，再测带编号的改造版、限流、慢端、阶梯及重连。缺少可选的 before 镜像会明确跳过。单机端口 6297，集群 6280–6283，用 `BENCH_HTTP_PORT`、`BENCH_CLUSTER_PORT` 修改。只使用空项目，结束后清除测试卷。用 `MOD_BUILD` 指定预期改造版构建号。
- `bench/run.sh` 连接已启动的测试项目，指定 `PROJECT` 和 `URL`。每行记录运行构建、正文长度与格式，`accepted_per_s` 只计采样期 202，消息和去重表行数包括预热及额外限流账号。逐端统计仅含已确认样本的首份送达时间，`delivery_issues` 列出样本、接收端序号和实际份数。慢端与重连另按消息序号检查。
