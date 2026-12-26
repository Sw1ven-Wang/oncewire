# 亲手复现：三个安全的练习

[返回目录](README.md)

练习只涉及本机的隔离环境。开始前确认工作区没有未保存的改动（`git status`）。

## 练习一　观察会话序号

不改任何文件。

1. `scripts/lab.sh mod up`，打开 http://localhost:6060，用 alice 登录并打开一个群。
2. 按 F12，“网络”面板筛选 WS，点开连接看“消息”。
3. 发送“一”“二”“三”。

**预期**：每条发出的 `pub` 都有不同的 `x-im-cmid`；收到的 `ctrl` 中 `code` 为 202，`seq` 每次加 1。

**核对数据库**：

```bash
docker exec tinode-lab-mod-db-1 mysql -uroot -ptinode-local tinode -e \
  "SELECT topic,seqid,cmid FROM msgdedup ORDER BY createdat DESC LIMIT 3"
```

**恢复**：无需恢复。

## 练习二　调整重连等待

**改动文件**：`webapp/vendor/tinode-js/src/config.js`，把 `BACKOFF_BASE` 从 `2000` 改为 `10000`。

1. 改之前先看效果：打开网页，运行 `docker restart tinode-lab-mod-tinode-1`，记录多久恢复。
2. 修改后运行 `scripts/lab.sh mod up`，刷新网页，再重启一次服务。

**预期**：第一次等待从 1–3 秒变成 5–15 秒。范围是随机的，目的是避免所有人在同一瞬间重连。

**验证**：`cd webapp && npx jest --runInBand vendor/tinode-js/src/connection.test.js`。这时测试**会失败**，因为它检查了等待时间的上下限。这正是测试的作用。

**恢复**：`git checkout webapp/vendor/tinode-js/src/config.js`，再运行 `scripts/lab.sh mod up`。

## 练习三　让服务器“收到却不回信”

不改任何文件，使用独立的故障构建和独立数据。

```bash
scripts/lab.sh fault up
BASE=http://127.0.0.1:6065 PROJECT=tinode-lab-fault node tests/m1-t04-fault.mjs
```

**预期**：6 项 PASS。服务端在提交前后等位置被中断，客户端用同一编号重试，最后每个编号只有一条消息。

**对照原版**：`reports/evidence/m1/base-double-bubble-bob.png` 是原版在同样故障下的结果，Bob 看到两条。

**恢复**：`scripts/lab.sh fault down`。普通构建不包含故障代码，无法通过配置打开。
