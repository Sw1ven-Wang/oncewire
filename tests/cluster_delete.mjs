// 集群中从任意节点删除：为所有人删除消息、群主删群、双方删除私聊后重新开始。每次都必须及时得到应答，节点间不断链。
// 用法：NODES=url,url,url node tests/cluster_delete.mjs（单机时只给一个地址）
import { signup, group, cmid, CMID, sleep } from './lib/tn.mjs';
const nodes = (process.env.NODES || 'http://127.0.0.1:6081,http://127.0.0.1:6082,http://127.0.0.1:6083').split(','), N = nodes.length;
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const pub = (c, topic, content) => c.req('pub', { topic, head: { [CMID]: cmid() }, content });
const owner = await signup(nodes[0]), peers = [];
for (let n = 0; n < N; n++) peers.push(await signup(nodes[n]));
// 同一账号同时连在每个节点上：群由节点 0 承载，其余节点都是代理。
const { Client } = await import('./lib/tn.mjs');
const same = []; for (const base of nodes) { const c = new Client(base, 's'); await c.connect(); const [u, p] = [owner.secret.split(':')[0], owner.secret.split(':')[1]]; await c.login(u, p); same.push(c); }
for (let n = 0; n < N; n++) {
  const g = await group(owner, peers, '删' + n); for (const c of same) await c.sub(g);
  for (let i = 0; i < 4; i++) await pub(owner, g, '第' + i);
  const terms = [...same, ...peers].map(c => c.pres.filter(p => p.what === 'term').length);
  const t0 = Date.now(), one = await same[n].req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low: 2 }] }).catch(e => ({ code: e.message }));
  ok(one.code === 200 && one.params?.delseq?.[0]?.low === 2, `入口${n}：为所有人删除一条`, one.code, JSON.stringify(one.params), Date.now() - t0 + 'ms');
  const again = await same[n].req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low: 2 }] }).catch(e => ({ code: e.message }));
  ok(again.code === 200 && 'delseq' in again.params && !again.params.delseq?.length, `入口${n}：重复删除`, again.code, JSON.stringify(again.params));
  const all = await same[n].req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low: 1, hi: 5 }] }).catch(e => ({ code: e.message }));
  ok(all.code === 200 && all.params?.delseq?.length === 2, `入口${n}：清空只报告其余消息`, all.code, JSON.stringify(all.params));
  await sleep(1200);
  ok([...same, ...peers].every((c, i) => c.pres.filter(p => p.what === 'term').length === terms[i]), `入口${n}：节点间没有断链`);
  // 一半情况下从没有打开该群的节点删除。
  if (n % 2) { await same[n].leave(g); await peers[n].leave(g); await sleep(200); }
  const gone = await same[n].req('del', { topic: g, what: 'topic', hard: true }).catch(e => ({ code: e.message })); await sleep(300);
  await peers[(n + 1) % N].leave(g); const rejoin = await peers[(n + 1) % N].sub(g);
  ok(gone.code === 200 && rejoin.code >= 400, `入口${n}：群主删群`, gone.code, '成员再加入', rejoin.code);
}
await Promise.all(Array.from({ length: 6 * N }, async (_, i) => {
  const n = i % N, a = await signup(nodes[n]), b = await signup(nodes[(n + 1) % N]);
  // A 之后不进入会话，直接在列表里删除。
  await a.sub(b.uid); await b.sub(a.uid); await pub(a, b.uid, '旧'); await a.leave(b.uid);
  const c1 = (await a.req('del', { topic: b.uid, what: 'topic', hard: true })).code; await sleep(200);
  const c2 = (await b.req('del', { topic: a.uid, what: 'topic', hard: true })).code;
  let s; for (let i = 0; i < 40; i++) { s = await b.sub(a.uid).catch(e => ({ code: 999 })); if (s.code < 400) break; await sleep(250); }
  const p = await pub(b, a.uid, '新');
  ok(c1 < 300 && c2 < 300 && s.code < 400 && p.code === 202, `入口${n}：双方删除后可以重新聊天`, c1, c2, s.code, p.code);
  await a.remove(); await b.remove(); a.close(); b.close();
}));
// 双方删除后重新开始，此时主节点仍开着这个会话。新消息必须从 1 编号，对方能读到，且不会被清掉。
const login = async (base, who) => { const c = new Client(base, 'd2'); await c.connect(); await c.login(...who.secret.split(':')); return c; };
const again = async (c, uid) => { let s; for (let i = 0; i < 40; i++) { s = await c.sub(uid).catch(() => ({ code: 999 })); if (s.code < 400) break; await sleep(250); } return s.code; };
const restart = async (n, twoDevices) => {
  const a = await signup(nodes[n]), b = await signup(nodes[(n + 1) % N]), a2 = await login(nodes[(n + 2) % N], a);
  await a.sub(b.uid); await b.sub(a.uid); for (let i = 0; i < 3; i++) await pub(a, b.uid, '旧');
  if (!twoDevices) await a.leave(b.uid);
  await sleep(3000); // 代理节点上的会话此时已卸载
  // 从没有打开该会话的节点删除，另一台设备或对方仍开着它。
  const c1 = (await (twoDevices ? a2 : a).req('del', { topic: b.uid, what: 'topic', hard: true })).code; await sleep(200);
  const alone = (await pub(b, a.uid, '对方仍可发送')).code;
  const c2 = (await b.req('del', { topic: a.uid, what: 'topic', hard: true })).code;
  const s1 = await again(a, b.uid), p = await pub(a, b.uid, '新');
  b.data.length = 0; const s2 = await again(b, a.uid);
  await b.req('get', { topic: a.uid, what: 'data', data: { limit: 24 } }).catch(() => {}); await sleep(300);
  const last = (await b.req('get', { topic: a.uid, what: 'desc' }).catch(() => ({}))).desc?.seq;
  const got = b.data.filter(d => d.topic === a.uid).map(d => d.seq + d.content);
  ok(c1 < 300 && alone === 202 && c2 < 300 && s1 < 400 && p.code === 202 && p.params.seq === 1 && s2 < 400 && last === 1 && [...new Set(got)].join() === '1新',
    `入口${n}：${twoDevices ? '另一台设备开着' : '对方开着'}时双方删除并重新开始`, c1, alone, c2, s1, p.code, p.params?.seq, s2, '最新编号 ' + last, got.join());
  await a.remove(); await b.remove(); for (const c of [a, a2, b]) c.close();
};
await Promise.all(nodes.flatMap((_, n) => [0, 1, 2].flatMap(() => [restart(n, false), restart(n, true)])));
// 删除账号：该账号在每个节点上的会话都断开，其他人尚未登录的连接不受影响。
for (let n = 0; n < N; n++) {
  const a = await signup(nodes[n]), others = await Promise.all(nodes.map(base => login(base, a)));
  const guests = await Promise.all(nodes.map(async base => { const c = new Client(base, 'guest'); await c.connect(); return c; }));
  const code = (await a.remove()).code; await sleep(1000);
  ok(code === 200 && others.every(c => c.closed) && !guests.some(c => c.closed), `入口${n}：删除账号`, code, '该账号的会话已断开', others.map(c => c.closed).join(), '未登录的连接被误断', guests.map(c => c.closed).join());
  for (const c of [...others, ...guests]) c.close();
}
for (const c of [owner, ...peers]) await c.remove();
process.exit(bad ? 1 : 0);
