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
  const original = (await a.sub(b.uid)).params?.instance; await b.sub(a.uid);
  for (let i = 0; i < 5; i++) saved.push((await a.req('pub', { topic: b.uid, head: { [CMID]: cmid() }, content: '第' + i })).code);
  const del = (c, peer) => c.req('del', { topic: peer, what: 'topic', hard: true }).then(r => r.code);
  const codes = [await del(a, b.uid)]; await sleep(200); codes.push(await del(a, b.uid)); await sleep(200); codes.push(await del(a, b.uid)); await sleep(300);
  const left = await count(b, a.uid);
  check(saved.every(c => c === 202) && left === 5, `入口${n}：重复删除后对方仍有全部历史`, `应答 ${codes}，剩 ${left}/5 条`);
  check(codes.join() === '200,304,304', `入口${n}：同一人重复删除无副作用`);
  const blocked = await a.sub(b.uid, {instance: original});
  check(blocked.code === 409 && blocked.params?.what === 'instance', `入口${n}：后台重试不恢复已删订阅`);
  const rejoin = await a.sub(b.uid);
  check(!!original && rejoin.params?.instance === original && await count(a, b.uid) === 5,
    `入口${n}：主动重加保留原段和历史`);
  check(await del(a, b.uid) === 200, `入口${n}：重加后仍可删除`);
  const last = await del(b, a.uid); await sleep(300);
  check(last < 300, `入口${n}：对方也可以删除`, String(last));
  await a.remove(); await b.remove(); a.close(); b.close();
}
// A cold join by the remaining member restores the other side even when the
// web client supplies an instance. Neither the probe nor the list may join B.
{
  const a = await signup(nodes[0]), b = await signup(nodes.at(-1));
  const instance = (await a.sub(b.uid)).params.instance;
  await b.sub('me');
  await b.sub(a.uid);
  await b.req('del', {topic: a.uid, what: 'topic'});
  await a.leave(b.uid);
  await sleep(8000);
  const joined = await a.sub(b.uid, {instance});
  const sent = await a.pub(b.uid, 'after-return', {'x-im-instance': instance, [CMID]: cmid()});
  const contacts = await b.req('get', {topic: 'me', what: 'sub'});
  check(!!instance && joined.params?.instance === instance && sent.code === 202 &&
    contacts.sub?.some(s => s.topic === a.uid && s.instance === instance && s.seq === sent.params.seq),
    '单方删除后，另一方带标识冷加入并发消息，删除方列表恢复');
  const restored = await b.sub(a.uid, {instance});
  check(restored.code === 200 && restored.params.instance === instance &&
    (await b.history(a.uid)).some(m => m.seq === sent.params.seq && m.content === 'after-return'),
    '删除方在原段收到新消息');
  await a.remove(); await b.remove(); a.close(); b.close();
}
process.exit(failed ? 1 : 0);
