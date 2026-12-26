// 冒烟：重新登录后历史仍在、文件上传下载一致、非成员能否凭链接下载（记录现状）、可选跨节点。
// BASE=发送端节点，BASE2=接收端节点（默认相同）；AFTER_RESTART=群名 时只核对历史。
import { user, group, sleep, API_KEY, until } from '../lib/tn.mjs';
import { createHash, randomBytes } from 'node:crypto';
const B = process.env.BASE, B2 = process.env.BASE2 || B;
const sha = b => createHash('sha256').update(b).digest('hex');
let bad = 0; const ok = (n, v, x = '') => { console.log(v ? 'PASS' : 'FAIL', n, x); if (!v) bad++; };
if (process.env.AFTER_RESTART) {
  const a = await user('alice', B); await a.sub(process.env.AFTER_RESTART);
  const h = await a.history(process.env.AFTER_RESTART); ok('history after restart', h.length === 3, h.map(d => d.seq).join()); process.exit(bad);
}
const alice = await user('alice', B), bob = await user('bob', B2), dave = await user('dave', B2);
const g = await group(alice, [bob], '冒烟群'); console.log('GROUP', g);
const t0 = performance.now(); const c = await alice.pub(g, '一'); await until(() => bob.data.find(d => d.topic === g && d.seq === c.params.seq));
ok('realtime', true, (performance.now() - t0).toFixed(1) + 'ms');
const body = randomBytes(300_000), fd = new FormData();
fd.set('id', '1'); fd.set('topic', g); fd.set('file', new Blob([body]), 'a.bin');
const H = u => ({ 'X-Tinode-APIKey': API_KEY, 'X-Tinode-Auth': 'Token ' + u.token });
const up = await (await fetch(B + '/v0/file/u/', { method: 'POST', headers: H(alice), body: fd })).json();
ok('upload', up.ctrl?.code === 200, JSON.stringify(up.ctrl)); const url = up.ctrl.params.url;
await alice.req('pub', { topic: g, content: { txt: ' ', fmt: [{ at: -1, len: 0, key: 0 }], ent: [{ tp: 'EX', data: { mime: 'application/octet-stream', name: 'a.bin', ref: url, size: body.length } }] } , extra: undefined });
await alice.pub(g, '三');
const get = async u => { const r = await fetch(B2 + url, { headers: H(u) }); return [r.status, sha(Buffer.from(await r.arrayBuffer()))]; };
const [s, h] = await get(bob); ok('member download identical', s === 200 && h === sha(body), s);
const [s2, h2] = await get(dave); console.log('OBSERVE non-member download status', s2, 'got file:', h2 === sha(body));
bob.close(); await sleep(100); const bob2 = await user('bob', B2); await bob2.sub(g); ok('relogin history', (await bob2.history(g)).length === 3);
process.exit(bad);
