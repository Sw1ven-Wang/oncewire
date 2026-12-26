# 学习目录

为没有后端经验的读者编写。每节先讲看得见的现象，再讲代码。流程图需要支持 Mermaid 的查看器（GitHub、VS Code 预览均可）。

1. [先跑一遍](01-demo.md)：三分钟演示，附截图
2. [一条消息的旅行](02-message.md)：时序图与故障流程图
3. 源码导读，共七课
   1. [浏览器交互](lessons/1-browser.md)
   2. [Go 收包](lessons/2-receive.md)
   3. [MySQL 存储](lessons/3-mysql.md)
   4. [实时推送](lessons/4-push.md)
   5. [离线补拉](lessons/5-catchup.md)
   6. [集群路由](lessons/6-cluster.md)
   7. [文件上传](lessons/7-upload.md)
4. [为什么这样做](04-why.md)
5. [亲手复现](05-labs.md)

代码链接带行号，由 `node scripts/docs-refs.mjs --check` 校验。
