# Oncewire

**Go 即时通信系统，围绕高并发消息写入、弱网可靠传输、分布式限流、异步通知与集群故障恢复进行架构优化，支持三节点部署及相邻版本滚动升级。**

![Go](https://img.shields.io/badge/Go-00ADD8?logo=go&logoColor=white)
![React](https://img.shields.io/badge/React-20232A?logo=react&logoColor=white)
![WebSocket](https://img.shields.io/badge/WebSocket-3949AB?logo=socketdotio&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-4479A1?logo=mysql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?logo=redis&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-231F20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-326CE5?logo=kubernetes&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-E6522C?logo=prometheus&logoColor=white)

*A Go instant messaging system built for unreliable networks and failing nodes: idempotent writes, gap-free catch-up, a rate limit shared by three nodes, transactional notifications and rolling upgrades between adjacent versions. Based on [Tinode](https://github.com/tinode) v0.25.5. The interface is available in Chinese and English; the documentation is in Chinese.*

[架构](#架构) · [性能对比](#性能对比) · [故障实验](#故障实验) · [开发贡献](#开发贡献) · [10 分钟体验](#10-分钟体验) · [文档目录](#目录)

| 单机热门群每秒 200 条 | 同负载对比原版 | 三节点共享限流 | 逐台升级与回退 |
| :---: | :---: | :---: | :---: |
| 503 拒绝 **4,485 → 0**<br/>确认 P95 **1,431 → 33 毫秒** | 热门群确认 P95<br/>**18.4–19.9 → 10.2–12.9 毫秒** | 同一账号连三个节点<br/>放行 **177 → 59 条**，等于理论上限 | 三升三降，确认 1,537 条<br/>**丢失 0、重复 0** |

## 架构

```mermaid
flowchart TB
    web["<b>React 网页</b><br/>待发队列 · 断线补齐 · 分片续传"]
    gw["<b>Nginx 入口</b>"]
    subgraph cluster["三节点聊天集群（Go），节点间两两 RPC"]
        direction LR
        n0["<b>节点 0</b>"]
        n1["<b>节点 1</b>"]
        n2["<b>节点 2</b>"]
        n0 <--> n1
        n1 <--> n2
    end
    redis[("<b>Redis</b>（可选）<br/>账号共享额度")]
    mysql[("<b>MySQL</b><br/>消息 · 序号 · 去重 · 发件箱")]
    kafka[["<b>Kafka</b>（可选）<br/>六分区通知主题"]]
    notify["<b>通知进程</b>（可选）<br/>建任务 · 重查 · 重试"]
    push["推送服务"]
    prom["<b>Prometheus</b> · Grafana"]

    web <-- "WebSocket" --> gw
    gw <--> cluster
    cluster -- "Lua 原子扣额" --> redis
    cluster -- "单事务写入" --> mysql
    cluster -- "转发发件箱" --> kafka
    kafka --> notify
    notify <-- "任务与租约" --> mysql
    notify --> push
    prom -. "采集指标" .-> cluster
```

一条消息的路径：

1. **接入节点**检查账号额度，把消息转给会话所在的主节点。每个会话同一时间只由一个节点负责写入，靠租约保证。
2. **主节点**在一个 MySQL 事务里写入序号、消息和去重记录。启用通知时，发件箱也在这个事务里。
3. 提交后再确认和广播。网页没等到确认，就用同一个业务编号重试，数据库返回原来的序号。
4. **私聊通知**由发件箱经 Kafka 交给通知进程，发送前重查可见性和静默，失败退避重试。

单机模式只需要一个 Go 进程和 MySQL。Redis、Kafka、监控和 Kubernetes 都是可选项。

## 性能对比

所有数据来自同一台 3 核、7.8 GB 内存的虚拟机，压测程序、服务端和数据库都在上面。请看同条件的前后对照，不要把绝对值当作线上容量。

**与原版 Tinode v0.25.5 对比**，延迟单位为毫秒，多轮写作“最小–最大”：

| 场景 | 指标 | 原版 | Oncewire |
| --- | --- | ---: | ---: |
| 100 人同群，每秒 80 条 | 确认 P95 | 18.4–19.9 | **10.2–12.9** |
| 20 个五人群，合计每秒 80 条 | 确认 P95 | 14.7–15.8 | **9.8–9.9** |
| 客户端卡顿 8 秒后恢复 | 连接保持 | 0 / 3 | **3 / 3** |
| 网页打开 1,500 条消息 | 消息节点数 | 1,501 | **67** |
| 同上 | 长任务总时长 | 1,570 | **499** |
| 同上 | JS 内存 | 37 MiB | **10 MiB** |

Oncewire 的延迟已包含去重。代价是数据库语句从每秒约 404 条增加到 645 条。

**本项目内的优化前后**：

| 优化 | 场景 | 优化前 | 优化后 |
| --- | --- | ---: | ---: |
| 同群小批提交 | 单机，热门群每秒 200 条，确认率 | 75.1% | **100%** |
| 同群小批提交 | 同上，503 拒绝 | 4,485 | **0** |
| 同群小批提交 | 同上，确认 P95（毫秒） | 1,431.2 | **33.1** |
| 未启用推送时不再统计角标 | 热门群每秒 80 条，数据库 CPU | 100–101% | **10%** |
| Redis 共享额度 | 同一账号连三个节点持续超发，约 3 秒内放行 | 177 条 | **59 条**（上限 59） |
| 事务发件箱与 Kafka | 80 条私聊，接收端变慢，漏掉的通知（测试队列容量为 8） | 68 | **0** |

小批提交会让同机的普通群略慢，确认 P95 从 13.1 升到 15.2 毫秒。消息分散到 20 个群时，单机写入 800 条/秒没有失败。

详见 [性能报告](reports/performance.md)、[热门群报告](reports/hot-group.md)、[共享额度报告](reports/global-rate-limit.md) 和 [通知恢复报告](reports/notification-recovery.md)。

## 故障实验

每轮都按业务编号核对客户端确认、数据库和接收端。下表各轮中，已确认的消息没有丢失或重复。

| 注入的故障 | 结果 |
| --- | --- |
| 强制杀死会话所在节点 | 单次发送最慢 3.0 秒，正常重启时 1.4 秒 |
| 断开两个节点间的链路 8 秒 | 受影响的会话最长 9.3 秒发不出消息 |
| 写库提交前失败、提交后进程退出 | 6 / 6 通过。前者没有写入，后者重试得到原序号 |
| 暂停 Redis 30 秒 | 无法核实额度就拒绝新发送，历史照常可读。恢复后 2.5 秒内全部补发成功 |
| 暂停 Kafka 60 秒 | 96 条消息照常确认，恢复后 1.2 秒通知追平 |
| 推送接收端连续报错 310 秒 | 失败 199 次后，16 条通知全部受理 |
| 删除 Kafka 数据卷 | 运行补投命令后，24 条通知全部重新发布并受理 |
| 三节点逐台升级、逐台回退，各三轮 | 确认 1,537 条，明确拒绝 17 次并重试成功，最长确认间隔 3.2 秒 |
| 数据库升级中途被强杀 | 重跑后完成，已有消息和附件记录的摘要不变 |
| 超额发送、暂停通知、替换节点同时发生，三轮 | 371 条消息在库中各一行，在线页面各显示一次，离线通知各受理一次 |

**这些实验没有证明的事：**

- 所有节点在同一台机器上，没有跨机器、数据库故障切换或公网环境的数据。
- 滚动升级在单机 Kubernetes 上验证，只支持相邻版本，替换节点时可能短暂拒绝写入。Compose 部署升级需要整组停机。
- 通知只对接过模拟接收端，没有接真实推送服务。
- 首次混合版本运行时，有一个页面 90 秒没收到确认，后续重跑没有再现，原因未查明。

详见 [验收报告](reports/acceptance.md)、[滚动升级报告](reports/rolling.md)、[节点恢复报告](reports/k8s-recovery.md) 和 [联合演练](reports/joint-drill.md)。

## 开发贡献

Oncewire 在 Tinode v0.25.5 上开发。账号、会话协议、群权限、集群转发和网页基础界面来自上游，下面是本项目的改动：

| 方向 | 解决的问题 | 做法 | 代码 |
| --- | --- | --- | --- |
| 消息写入 | 确认丢失后重试会重复，热门群逐条写库会排队 | 业务编号、去重表和序号同事务提交，同群消息小批写入 | [`message_save.go`](chat/server/db/mysql/message_save.go) |
| 弱网传输 | 断线、刷新或乱序后，消息可能遗漏或重复 | 待发队列、按序号补齐历史、文件分片续传 | [`outbox.js`](webapp/src/lib/outbox.js)、[`history-sync.js`](webapp/src/lib/history-sync.js)、[`transfers.js`](webapp/src/lib/transfers.js) |
| 限流与过载 | 账号刷屏或数据库变慢会拖累其他会话，多节点各算各的额度 | Redis Lua 令牌桶、熔断、按写库耗时逐步拒绝 | [`redis_limit.go`](chat/server/redis_limit.go)、[`limits.go`](chat/server/limits.go) |
| 异步通知 | 推送队列满或进程退出时，通知会丢 | 事务发件箱、Kafka 分区保序、带租约的设备任务 | [`notify/`](chat/server/notify) |
| 集群恢复 | 断网或换主时可能出现两个主节点 | 主节点租约、退出前按连接排空、断线后重新订阅 | [`cluster_lease.go`](chat/server/cluster_lease.go)、[`cluster.go`](chat/server/cluster.go) |
| 滚动升级 | 新旧版本不能混跑 | 协议协商、数据库兼容下限、逐台发布与回退脚本 | [`protocol.md`](deploy/protocol.md)、[`roll.py`](deploy/k8s/roll.py) |
| 可观测性 | 只有原始计数，拥堵时看不出卡在哪一步 | 分段耗时、拒绝原因、发送追踪和监控面板 | [`trace.go`](chat/server/trace.go)、[`monitoring/`](deploy/monitoring) |
| 网页 | 长列表卡顿，界面语言只能靠网址切换 | 只渲染可见消息、保持阅读位置、中英文即时切换 | [`message-window.jsx`](webapp/src/widgets/message-window.jsx)、[`language.js`](webapp/src/lib/language.js) |

服务端 Go 代码新增约 1.2 万行，网页端约 4,000 行，不含测试和随仓库保存的通信库源码。Go 测试从上游的 389 个增加到 629 个，网页与通信库共 504 个单元测试，另有浏览器、集群和 Kubernetes 故障脚本。

逐项对照见 [改动说明](docs/changes.md)。对比全部源码：`git diff upstream-baseline -- chat webapp`。

## 10 分钟体验

```bash
git clone https://github.com/Sw1ven-Wang/oncewire.git && cd oncewire
scripts/lab.sh mod up      # Windows：双击 启动.cmd
```

不需要付费接口或外网账号，所有端口默认只在本机开放。

**需要**：Docker（Windows 用 Docker Desktop，Linux 用 Docker Engine 加 Compose 插件），约 4 GB 空闲内存。首次构建需要联网下载依赖。

| | Windows | Linux |
| --- | --- | --- |
| 启动 | 双击 `启动.cmd` | `scripts/lab.sh mod up` |
| 停止（保留聊天记录） | 双击 `停止.cmd` | `scripts/lab.sh mod down` |
| 启动三节点集群 | 双击 `启动集群.cmd` | `scripts/lab.sh cluster up` |
| 停止集群 | 双击 `停止集群.cmd` | `scripts/lab.sh cluster down` |

1. 启动后打开 http://localhost:6060 （集群为 http://localhost:6080 ，三个节点分别是 6081、6082、6083）。
2. 登录演示账号：`alice/alice123`、`bob/bob123`、`carol/carol123`。三个账号要用互不影响的窗口，例如普通窗口、无痕窗口、另一个浏览器。
3. 按 [三分钟演示](docs/learn/01-demo.md) 操作。

![群聊界面](docs/learn/img/group.png)

启动脚本总是从本目录的源码构建，并核对网页上的版本号；构建失败会直接报错，不会改用官方镜像。版本号可在 http://localhost:6060/build-id.txt 查看。

**已实测**：Linux 上的全部命令；Windows 脚本 `lab.ps1` 在 PowerShell 7（Linux 容器）中跑通。**未实测**：在真实 Windows 上双击 `.cmd`。

## 出问题时

<details>
<summary>展开</summary>

| 现象 | 处理 |
| --- | --- |
| 提示 Docker 没有运行 | 打开 Docker Desktop，显示 Running 后再启动 |
| 看到“正在排队” | 同一会话按原顺序重试。明确失败或自动重试用尽后，下一条会继续发送，失败草稿可另行处理。 |
| 看到“原私聊已删除或无法确认” | 展开顶部提示查看每条消息是未发送还是可能已送达，确认后重发或丢弃。双方删除再重开后，旧消息不会自动发到新私聊。确认跨会话重发时，编辑稿作为普通消息发送，引用保留正文但不再跳转到原消息。 |
| 提示 `Wrong DB version` | 数据库是旧版本的。运行 `scripts/lab.sh mod upgrade`，会先备份再升级。Windows：`powershell -ExecutionPolicy Bypass -File scripts\windows\lab.ps1 mod upgrade` |
| 想换界面语言 | 登录页顶部，或“设置 → 通用”里选“中文 / English”。立即生效，选择保存在当前浏览器，退出登录后仍保留 |
| 端口被占用 | Linux：`HTTP_PORT=7060 scripts/lab.sh mod up`。Windows（PowerShell）：先 `$env:HTTP_PORT=7060`，再 `powershell -ExecutionPolicy Bypass -File scripts\windows\lab.ps1 mod up` |
| 网页打不开 | `scripts/lab.sh mod status` 和 `scripts/lab.sh mod logs` |
| 手动备份 | `scripts/lab.sh mod backup` 或 `powershell -ExecutionPolicy Bypass -File scripts\windows\lab.ps1 mod backup`。聊天会停机，复制输出的整个目录，完成后用 `up` 启动。 |
| 校验或回退 | `scripts/lab.sh mod verify .run/backup-…` 或 `powershell -ExecutionPolicy Bypass -File scripts\windows\lab.ps1 mod verify .run\backup-…`。把 `verify` 换成 `restore` 即可恢复，再启动对应版本。会先另存当前数据。旧版单个 SQL 无法恢复丢失的附件。 |

</details>

## 开放给其他电脑之前

默认只能从本机访问，这也是目前唯一验收过的用法。配置里的密钥沿用上游公开的样例，**知道样例的人可以伪造任何账号的登录**。开放访问之前必须先换掉 `deploy/tinode.conf` 和 `deploy/tinode-cluster.conf` 里的：

- `auth_config.token.key`：换掉后所有人需要重新登录。
- `api_key_salt`：换掉后还要用上游的 `keygen` 工具生成新的网页 API key。
- `store_config.uid_key`：只能在第一次启动之前换。已有数据后更换，所有账号编号都会错乱。

另外还需要 HTTPS，并删除演示账号。离线推送默认关闭；要启用，先把 `webapp/firebase-init.js` 里的上游示例换成自己的 Firebase 配置。

## 目录

| 位置 | 内容 |
| --- | --- |
| [`docs/learn/`](docs/learn/README.md) | 零基础学习路线，从 [先跑一遍](docs/learn/01-demo.md) 和 [第一课](docs/learn/lessons/1-browser.md) 开始 |
| [`reports/acceptance.md`](reports/acceptance.md) | T01–T14 验收结果、证据和重跑命令 |
| [`reports/performance.md`](reports/performance.md) | 压测环境、改前改后数据、瓶颈 |
| [`reports/hot-group.md`](reports/hot-group.md)、[`global-rate-limit.md`](reports/global-rate-limit.md)、[`notification-recovery.md`](reports/notification-recovery.md) | 热门群小批提交、共享额度、通知恢复 |
| [`reports/rolling.md`](reports/rolling.md)、[`k8s-recovery.md`](reports/k8s-recovery.md) | 跨版本滚动升级、节点替换与长连接恢复 |
| [私聊联合演练](reports/joint-drill.md) | 同一账号从三个入口发信，按业务编号核对共享限流、节点替换、浏览器补齐和离线通知 |
| [`docs/changes.md`](docs/changes.md) | 上游已有什么、本项目改了什么、保留了哪些限制 |
| [`deploy/README.md`](deploy/README.md) | 集群升级、限流参数、监控面板、追踪 |
| `chat/`、`webapp/` | 服务端与网页端的完整源码。通信库的改动在 `webapp/vendor/tinode-js/` |
| `tests/`、`bench/` | 可重跑的验收脚本与压测程序 |
| `scripts/`、`deploy/` | 启动脚本、Compose、数据库与监控配置 |

## 重跑测试

<details>
<summary>展开</summary>

```bash
npm ci --prefix tests && npx --prefix tests playwright install chromium    # 只需一次，需要 Node 24
tests/t01.sh                              # 独立空项目，重启后重登核对私聊和群聊
MSG_RATE=0 scripts/lab.sh mod up          # 功能测试要快速写入大量消息，关闭单账号限速
export MSG_RATE=0
node tests/run-m1.mjs && node tests/run-m2.mjs && node tests/run-m3.mjs && node tests/m6-upload.mjs
unset MSG_RATE; scripts/lab.sh mod up     # 恢复默认配置
node tests/m5-limits.mjs && node tests/m4-slow-client.mjs
```

网页单测另装本地依赖，需要 Node 24。Go 服务端测试需要 Go 1.26.10。数据库测试另需设置 `TEST_MYSQL_DSN`，见 [验收报告](reports/acceptance.md)。

```bash
npm ci --prefix webapp
npm test --prefix webapp
go -C chat test -p 1 -race -tags mysql ./server
```

压测先运行 `scripts/lab.sh base build` 和 `scripts/lab.sh mod build`，再用 `bench/all.sh`。需要 Bash、Go、curl、jq 和 Docker。默认使用独立项目，结果保存在每批新建的 `.run/bench-results.*` 目录。单次运行 `bench/run.sh 标签 hot many` 默认带业务编号，`LEGACY=1` 切到旧格式。详见 [部署说明](deploy/README.md)。

</details>

## 来源与许可证

Oncewire 是 Tinode v0.25.5 的修改版，与 Tinode 官方无关。整体以 [GPL-3.0](LICENSE) 发布。

| 部分 | 来源 | 许可证 |
| --- | --- | --- |
| `chat/` | [tinode/chat](https://github.com/tinode/chat/tree/v0.25.5) | GPL-3.0 |
| `webapp/` | [tinode/webapp](https://github.com/tinode/webapp/tree/v0.25.5) | Apache-2.0 |
| `webapp/vendor/tinode-js/` | [tinode/tinode-js](https://github.com/tinode/tinode-js/tree/v0.25.5) | Apache-2.0 |

详见 [NOTICE](NOTICE) 和 [UPSTREAM.md](UPSTREAM.md)。改了什么见 [改动说明](docs/changes.md)。
