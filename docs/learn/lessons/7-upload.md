# 第七课　文件上传：断网后为什么不用从头传

[返回目录](../README.md)

**现象**：Carol 上传一个 64 MiB 的文件，传到一半断网。网络恢复后进度条从原处继续。刷新页面后，页面提示重新选择同一个文件，随后也只补传缺少的部分。

**原因**：文件被切成 4 MiB 的小块，叫做**分片**。服务端每收到一片就在 MySQL 里记一笔，这份记录叫**上传会话**。浏览器先问“你有哪些片”，再补上缺的。

**摘要**（SHA-256）是由内容算出的一串固定长度的字符。内容差一个字节，摘要就完全不同，所以可以用来确认两份内容是否相同。

| 函数 | 输入 | 输出 / 作用 |
| --- | --- | --- |
| [`hashFile`](../../../webapp/src/lib/sha256.js#L73) | 文件 | 每一片和整个文件的摘要 |
| [`open`](../../../webapp/src/lib/transfers.js#L294) | 本地记录 | 找回或新建上传会话，得到已收到的片号 |
| [`upload`](../../../webapp/src/lib/transfers.js#L320) | 会话 | 只发送缺少的片，然后请求合并，返回文件地址 |
| [`handlePutPart`](../../../chat/server/hdl_files_chunked.go#L544) | 一片内容 | 核对长度和摘要，写入磁盘并登记 |
| [`WriteChunk`](../../../chat/server/media/fs/chunked.go#L77) | 数据流 | 临时文件写完后再改名，不会留下半片 |
| [`ChunkedPutPart`](../../../chat/server/db/mysql/chunked.go#L301) | 片号、摘要 | 同号同内容算成功，同号不同内容拒绝 |
| [`ChunkedClaimMerge`](../../../chat/server/db/mysql/chunked.go#L371) | 会话 | 只有一个请求能拿到合并资格 |
| [`MergeChunks`](../../../chat/server/media/fs/chunked.go#L164) | 全部分片 | 拼成文件并核对整个文件的摘要 |

**要点**：

- **重复完成只产生一个文件**。合并资格在数据库里登记，所以三个节点同时收到“完成”请求，也只有一个去合并，其他的得到同一个地址。
- **先有文件，再发消息**。附件消息使用固定的业务编号（第一课），重试不会出现两条。
- **没传完的会清理**。24 小时没有动静的会话过期，后台任务删除它的分片。

**断点**（这个测试需要一个一次性的 MySQL，先按[第三课](3-mysql.md)启动并设置 `TEST_MYSQL_DSN`；没设置时测试会直接跳过，断点不会命中）：

```bash
cd chat && go run github.com/go-delve/delve/cmd/dlv@v1.28.0 test --build-flags="-tags=mysql" ./server -- -test.v -test.run '^TestChunkedCommitWithLostReply$'
(dlv) break (*chunkedUploadManager).handlePutPart
(dlv) continue
(dlv) print chunkIdx
```

**练习**：刷新后重新选文件时，只比较文件名和大小够不够？

<details><summary>参考答案</summary>

不够。同名同大小的文件内容可能已经改过。前半部分来自旧文件、后半部分来自新文件，拼出来的就是坏文件。页面会重新计算整个文件的摘要，与断网前保存的比较，不同就拒绝并保留原来的进度。见 [`select`](../../../webapp/src/lib/transfers.js#L180) 和 [`work`](../../../webapp/src/lib/transfers.js#L268)。

运行真实浏览器测试，观察只补传缺块：

```bash
scripts/lab.sh mod up
node tests/m6-upload.mjs
```
</details>

下一篇：[为什么这样做](../04-why.md)
