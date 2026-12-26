// T14 演练的数据：write 写入并记录；check 逐条核对；new 验证升级后的新能力。
import { createHash, randomBytes } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { API_KEY, CMID, cmid, group, user } from './lib/tn.mjs';
const base = process.env.BASE, file = '.run/drill-data.json', mode = process.argv[2]; let bad = 0;
const ok = (v, m) => { console.log(v ? 'PASS' : 'FAIL', m); if (!v) bad++; }, sha = b => createHash('sha256').update(b).digest('hex');
const auth = c => ({ 'X-Tinode-APIKey': API_KEY, 'X-Tinode-Auth': 'Token ' + c.token });
const [a, b] = await Promise.all([user('alice', base), user('bob', base)]);
// 对象的键序不属于内容：原版按 Go 的规则输出，改造版直接输出数据库中的 JSON。数组顺序保留。
const sorted = v => Array.isArray(v) ? v.map(sorted) : v && typeof v === 'object' ? Object.fromEntries(Object.keys(v).sort().map(k => [k, sorted(v[k])])) : v;
const digest = rows => sha(JSON.stringify(sorted(rows.sort((x, y) => x.seq - y.seq).map(d => [d.seq, d.from, d.ts, d.head ?? null, d.content]))));
if (mode === 'write') {
  const g = await group(a, [b], '升级演练'); await a.sub(b.uid); await b.sub(a.uid);
  const bytes = randomBytes(300000), form = new FormData(); form.append('id', '1'); form.append('topic', g); form.append('file', new Blob([bytes]), '旧附件.bin');
  const url = (await (await fetch(base + '/v0/file/u/', { method: 'POST', headers: auth(a), body: form })).json()).ctrl.params.url;
  for (let i = 0; i < 40; i++) await (i % 2 ? a : b).pub(g, '旧消息 ' + i);
  await a.req('pub', { topic: g, content: { txt: ' ', fmt: [{ at: -1, len: 0, key: 0 }], ent: [{ tp: 'EX', data: { mime: 'application/octet-stream', name: '旧附件.bin', ref: url, size: bytes.length } }] } }, 5000, { attachments: [url] });
  await b.pub(a.uid, '私聊旧消息');
  writeFileSync(file, JSON.stringify({ rows: await b.history(g), g, url, sha: sha(bytes), group: digest(await b.history(g)), p2p: digest(await a.history(b.uid)) })); console.log('写入群消息 41 条、私聊 1 条、附件 1 个');
} else {
  const old = JSON.parse(readFileSync(file)); await a.sub(old.g); await b.sub(old.g); await a.sub(b.uid);
  if (mode === 'check') {
    const rows = await b.history(old.g); for (const r of rows) { const o = old.rows.find(x => x.seq === r.seq); if (JSON.stringify(o) !== JSON.stringify(r)) console.log('键序差异', JSON.stringify(o?.content), JSON.stringify(r.content)); }
    ok(rows.length === 41 && digest(rows) === old.group, '41 条群消息的序号、时间、正文与升级前逐条一致'); ok(digest(await a.history(b.uid)) === old.p2p, '私聊记录一致');
    const r = await fetch(base + old.url, { headers: auth(b) }); ok(r.status === 200 && sha(Buffer.from(await r.arrayBuffer())) === old.sha, '旧附件可下载且内容一致');
  } else {
    const id = cmid(), one = await a.pub(old.g, '新消息', { [CMID]: id }), two = await a.pub(old.g, '新消息', { [CMID]: id });
    ok(one.code === 202 && one.params.seq === 42 && two.params.dup && two.params.seq === 42, '升级后新消息接着旧序号，重试不重复'); }
}
process.exit(bad ? 1 : 0);
