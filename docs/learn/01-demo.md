# 先跑一遍：三分钟演示

[返回目录](README.md)

## 准备

1. 启动：Windows 双击 `启动.cmd`；Linux 运行 `scripts/lab.sh mod up`。看到“已就绪”后打开 http://localhost:6060 。
2. 准备三个互不影响的窗口：普通窗口、无痕窗口、另一个浏览器。分别登录 `alice/alice123`、`bob/bob123`、`carol/carol123`。

## 第 1 分钟　三个人聊天

| 操作 | 预期 |
| --- | --- |
| Alice 点左侧列表上方的“新建会话”图标，选“新群组”，填名称后创建 | 进入新群 |
| 点右上角菜单 →“信息”，在“成员”里加入 Bob 和 Carol | 标题下显示“3 位成员” |
| 三人各发一条 | 每条在其他两个窗口立刻出现，自己的气泡显示一个对勾（服务端已接收），对方看过后变成蓝色双勾（对方已读）；鼠标停在上面有文字说明 |

![群聊](img/group.png)

没看到消息时查服务端日志：`scripts/lab.sh mod logs`，找 `W` 或 `E` 开头的行。

## 第 2 分钟　断网与确认丢失

| 操作 | 预期 |
| --- | --- |
| Alice 按 F12 →“网络”→ 选“离线”，再发一条 | 气泡显示“待确认”和“重试”，消息没有丢 |
| 直接刷新 Alice 的页面（先切回在线） | 那条消息还在，并自动发出，Bob 只收到一条 |

![待确认](img/unconfirmed.png)

“服务端已经保存，只有确认丢了”这种情况用手很难做出来，由脚本制造。它在真实浏览器里丢掉第一次确认，再点重试，最后核对气泡和数据库：

```bash
npm ci --prefix tests && npx --prefix tests playwright install chromium   # 只需一次
node tests/m1-browser.mjs
```

## 第 3 分钟　离线补齐与文件续传

| 操作 | 预期 |
| --- | --- |
| 关掉 Bob 的窗口，Alice 和 Carol 继续发几条，再让 Bob 登录 | Bob 看到“以下是未读消息”分割线，缺的消息全部补齐 |
| Carol 点回形针，选一个大于 4 MB、小于 64 MB 的文件；上传中刷新页面 | 提示“请重新选择同一文件以继续” |
| 重新选择同一个文件 | 从已有进度继续，完成后群里只有一条附件消息 |

![断线补齐](img/reconnected.png)

![文件续传](img/upload.png)

本机网速太快、来不及刷新时，在 F12 的“网络”里把限速设为“3G”。

## 加演　停掉一台服务器

```bash
scripts/lab.sh cluster up            # Windows：双击 启动集群.cmd
```

打开 http://localhost:6081 登录 Alice，打开 http://localhost:6082 登录 Bob，两人连着不同的服务器，仍可聊天。然后停掉 Bob 那台：

```bash
docker stop tinode-lab-cluster-tinode-1-1     # 停止
docker start tinode-lab-cluster-tinode-1-1    # 恢复
```

Bob 的页面提示断线，恢复后自动重连并补齐。监控图表的启动方法见 [部署说明](../../deploy/README.md)。

![监控面板](img/monitoring.png)

## 失败时先查哪里

| 现象 | 查看 |
| --- | --- |
| 页面打不开 | `scripts/lab.sh mod status`，三个容器中 `init` 退出是正常的，`tinode` 和 `db` 应在运行 |
| 登录失败 | `scripts/lab.sh mod logs` 中的 `auth` 行 |
| 提示“发送太快，稍后自动重发” | 触发了每个账号每秒 10 条的限制，无需处理 |
| 上传失败 | `scripts/lab.sh mod logs` 中的 `media` 行；确认文件不超过 64 MB |

下一篇：[一条消息的旅行](02-message.md)
