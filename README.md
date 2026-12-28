# Oncewire

**可自行部署的中文网页聊天工具。网络再差，一条消息也只送达一次。**

*A self-hosted team chat for unreliable networks: retries never duplicate a message, reconnects fill every gap, uploads resume where they stopped. Go + React + MySQL, single node or a three-node cluster. Based on [Tinode](https://github.com/tinode) v0.25.5. The interface is available in Chinese and English: choose the language on the sign-in page or in Settings → General. The documentation is in Chinese.*

![群聊界面](docs/learn/img/group.png)

- **重试不会重复发送**：确认丢了可以放心重试，双方都只看到一条。
- **断线后能补齐**：离线期间的消息、删除和已读状态，重连后逐条补上。
- **文件不用从头传**：断网、暂停或刷新后，只补传缺少的部分。
- **节点停掉也不丢消息**：三节点集群下重启、强杀、断开链路，已确认的消息不丢不重。

不需要付费接口或外网账号，所有端口默认只在本机开放。测试方法和数据见 [验收报告](reports/acceptance.md) 与 [性能报告](reports/performance.md)。

```bash
git clone https://github.com/Sw1ven-Wang/oncewire.git && cd oncewire
scripts/lab.sh mod up      # Windows：双击 启动.cmd
```

## 10 分钟体验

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

启动脚本总是从本目录的源码构建，并核对网页上的版本号；构建失败会直接报错，不会改用官方镜像。版本号可在 http://localhost:6060/build-id.txt 查看。

**已实测**：Linux 上的全部命令；Windows 脚本 `lab.ps1` 在 PowerShell 7（Linux 容器）中跑通。**未实测**：在真实 Windows 上双击 `.cmd`。

## 出问题时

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
| [私聊联合演练](reports/joint-drill.md) | 同一账号从三个入口发信，按业务编号核对共享限流、节点替换、浏览器补齐和离线通知 |
| [`docs/changes.md`](docs/changes.md) | 上游已有什么、本项目改了什么、保留了哪些限制 |
| [`deploy/README.md`](deploy/README.md) | 集群升级、限流参数、监控面板、追踪 |
| `chat/`、`webapp/` | 服务端与网页端的完整源码。通信库的改动在 `webapp/vendor/tinode-js/` |
| `tests/`、`bench/` | 可重跑的验收脚本与压测程序 |
| `scripts/`、`deploy/` | 启动脚本、Compose、数据库与监控配置 |

## 重跑测试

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

## 来源与许可证

Oncewire 是 Tinode v0.25.5 的修改版，与 Tinode 官方无关。整体以 [GPL-3.0](LICENSE) 发布。

| 部分 | 来源 | 许可证 |
| --- | --- | --- |
| `chat/` | [tinode/chat](https://github.com/tinode/chat/tree/v0.25.5) | GPL-3.0 |
| `webapp/` | [tinode/webapp](https://github.com/tinode/webapp/tree/v0.25.5) | Apache-2.0 |
| `webapp/vendor/tinode-js/` | [tinode/tinode-js](https://github.com/tinode/tinode-js/tree/v0.25.5) | Apache-2.0 |

详见 [NOTICE](NOTICE) 和 [UPSTREAM.md](UPSTREAM.md)。改了什么见 [改动说明](docs/changes.md)。
