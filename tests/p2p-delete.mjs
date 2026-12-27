// 私聊删除：同一人重复删除，不能清空对方的历史；双方都删除后才清空。用法：BASE=… 或 NODES=url,url,url，node tests/p2p-delete.mjs
import { signup, cmid, CMID, sleep } from './lib/tn.mjs';
const nodes = (process.env.NODES || process.env.BASE || 'http://127.0.0.1:6060').split(',');
let failed = 0;
const check = (ok, text, extra = '') => { console.log(ok ? 'PASS' : 'FAIL', text, extra); if (!ok) failed++; };
const count = async (c, topic) => {
  await c.sub(topic); const r = await c.req('get', { topic, what: 'data', data: { limit: 50 } }); return r.params?.count || 0;
};
for (const [n, base] of nodes.entries()) {
  const a = await signup(base), b = await signup(nodes[(n + 1) % nodes.length]), saved = [];
  await a.sub(b.uid); await b.sub(a.uid);
  for (let i = 0; i < 5; i++) saved.push((await a.req('pub', { topic: b.uid, head: { [CMID]: cmid() }, content: '第' + i })).code);
  const del = (c, peer) => c.req('del', { topic: peer, what: 'topic', hard: true }).then(r => r.code);
  const codes = [await del(a, b.uid)]; await sleep(200); codes.push(await del(a, b.uid)); await sleep(200); codes.push(await del(a, b.uid)); await sleep(300);
  const left = await count(b, a.uid);
  check(saved.every(c => c === 202) && left === 5, `入口${n}：重复删除后对方仍有全部历史`, `应答 ${codes}，剩 ${left}/5 条`);
  const last = await del(b, a.uid); await sleep(300);
  check(last < 300, `入口${n}：对方也可以删除`, String(last));
  await a.remove(); await b.remove(); a.close(); b.close();
}
process.exit(failed ? 1 : 0);
