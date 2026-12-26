// 受害节点自己承载的会话：隔离期间别的节点接管、移除成员并发新消息；恢复后受害节点不得继续用旧内存状态。
// 用法：PROJECT=… PORT0=… node tests/cluster_isolated_master.mjs [stall|drop]
import { user, group, sql, cmid, CMID, sleep } from './lib/tn.mjs';
import { execFileSync } from 'node:child_process';
const mode = process.argv[2] || 'stall', P = process.env.PROJECT || 'tinode-lab-cluster', V = 2, box = `${P}-tinode-${V}-1`;
const port = n => `http://127.0.0.1:${+(process.env.PORT0 || 6081) + n}`;
const docker = (...a) => execFileSync('docker', a, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
const IPT = s => docker('run', '--rm', '--net', `container:${box}`, '--cap-add', 'NET_ADMIN', 'im-netfault', 'sh', '-c', s);
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
// carol 是群主：在受害节点建群（由该节点承载），另一台设备在节点 0。bob、dave 都连在受害节点。
const [carol, carol0, bob, dave] = [await user('carol', port(V)), await user('carol', port(0)), await user('bob', port(V)), await user('dave', port(V))];
const N = 4, T = []; for (let i = 0; i < N; i++) T.push(await group(carol, [bob, dave], `孤主${i}`));
for (const t of T) await carol0.sub(t);
for (const t of T) await carol.pub(t, '隔离前');
if (mode === 'drop') docker('build', '-q', '-t', 'im-netfault', '-f', 'tests/netfault.Dockerfile', 'tests');
const mark = new Map([[bob, bob.pres.length], [dave, dave.pres.length]]), out = [];
try {
  mode === 'stall' ? docker('pause', box) : IPT('for c in INPUT OUTPUT; do for d in sport dport; do iptables -A $c -p tcp --$d 12000 -j DROP; done; done');
  const until = Date.now() + 10000;
  await sleep(2500);
  await Promise.all(T.map(async t => {
    let evicted, seq; while (Date.now() < until && !(evicted && seq)) {
      const s = await carol0.sub(t, {}).catch(() => null); if (!s || s.code >= 400) { await sleep(200); continue; }
      if (!evicted) evicted = (await carol0.req('del', { topic: t, what: 'sub', user: dave.uid }, 2000).catch(() => null))?.code === 200;
      if (evicted) seq = (await carol0.pub(t, '隔离期间', { [CMID]: cmid() }, 2000).catch(() => null))?.params?.seq;
    } out.push({ t, evicted, seq }); }));
} finally { try { mode === 'stall' ? docker('unpause', box) : IPT('iptables -F INPUT; iptables -F OUTPUT'); } catch {} }
ok(out.every(x => x.evicted && x.seq), '前提：隔离期间存活节点已移除 dave 并发出新消息', JSON.stringify(out.map(x => [x.evicted, x.seq])));
await sleep(6000);
// 先查 bob：之后的写入会触发补播，掩盖漏收。
const has = (c, x) => c.data.some(d => d.topic === x.t && d.seq === x.seq), term = (c, x) => c.pres.slice(mark.get(c)).some(p => p.what === 'term' && p.src === x.t);
ok(out.every(x => has(bob, x) || term(bob, x)), '恢复后合法成员 bob 收到新消息或 term', out.map(x => (has(bob, x) ? 'data' : term(bob, x) ? 'term' : '无')).join());
// 被移除者用原连接、不重新加入，直接读写。
const pubs = await Promise.all(T.map(t => dave.pub(t, '越权消息').catch(e => ({ code: e.message }))));
ok(pubs.every(r => r.code >= 400), '恢复后被移除的 dave 不能发送', pubs.map(r => r.code).join());
const gets = await Promise.all(T.map(t => dave.req('get', { topic: t, what: 'data', data: { limit: 50 } }).catch(e => ({ code: e.message }))));
ok(gets.every(r => r.code >= 400), '恢复后被移除的 dave 不能拉历史', gets.map(r => r.code).join());
ok(!out.some(x => has(dave, x)), '被移除的 dave 没有得到隔离期间的消息');
process.exit(bad ? 1 : 0);
