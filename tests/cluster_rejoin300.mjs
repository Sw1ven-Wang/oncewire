// 300 个会话同时收到 term 再加入：恢复耗时、是否反复断链、客户端连接是否保持。
// 用法：PROJECT=… PORT0=… node tests/cluster_rejoin300.mjs <remote|local>   remote=会话由节点 0 承载，客户端在受害节点；local=会话由受害节点自己承载
import { spawnSync, execFileSync } from 'node:child_process';
import { user, group, sleep, until } from './lib/tn.mjs';
const where = process.argv[2] || 'remote', P = process.env.PROJECT || 'tinode-lab-cluster', V = 2, N = 300;
const port = n => `http://127.0.0.1:${+(process.env.PORT0 || 6081) + n}`, box = n => `${P}-tinode-${n}-1`;
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const owner = await user('alice', port(where === 'local' ? V : 0)), carol = await user('carol', port(V));
const topics = [];
for (let i = 0; i < N; i += 20) topics.push(...await Promise.all(Array.from({ length: 20 }, (_, k) => group(owner, [carol], `再加入${i + k}`))));
await Promise.all(topics.map(t => owner.pub(t, '之前')));
await until(() => topics.every(t => carol.data.some(d => d.topic === t)), 10000, '预热消息');
// 建立链路的日志行：恢复时每个方向一次，之后不得再增加。
const links = since => [0, 1, 2].flatMap(n => { const r = spawnSync('docker', ['logs', '--since', since, box(n)], { encoding: 'utf8', maxBuffer: 1 << 28 });
  return (r.stdout + r.stderr).split('\n').filter(l => l.includes('cluster: connected to')).map(l => `${n}:${l.trim().split('connected to')[1]}`); });
const mine = new Set(topics), termed = new Map(), joined = new Map(), codes = {}; let mark = carol.pres.length, stop = false, again = 0;
const rejoin = async t => { while (!stop) {
  const r = await carol.sub(t, { get: { what: 'data', data: { limit: 24 } } }).catch(e => ({ code: carol.closed ? 'closed' : 'timeout' }));
  codes[r.code] = (codes[r.code] || 0) + 1;
  if (r.code < 400) { joined.set(t, Date.now()); return; }
  await sleep(150 + Math.random() * 150); } };
const watch = (async () => { while (!stop) { for (; mark < carol.pres.length; mark++) { const p = carol.pres[mark];
  if (p.what === 'term' && mine.has(p.src)) { if (termed.has(p.src)) again++; termed.set(p.src, Date.now()); joined.delete(p.src); rejoin(p.src); } } await sleep(5); } })();
const since = new Date().toISOString();
execFileSync('docker', ['pause', box(V)]);
try { await sleep(3000); } finally { execFileSync('docker', ['unpause', box(V)]); }
const t0 = Date.now(), resumed = new Date(t0).toISOString();
await until(() => joined.size === N, 30000, '全部重新加入').catch(e => console.log('OBSERVE', e.message));
const last = m => m.size ? Math.max(...m.values()) - t0 : null;
console.log('OBSERVE', where, 'term', termed.size, '最后一个 term', last(termed) + 'ms', '全部重新加入', last(joined) + 'ms', '重复 term', again, '加入应答', JSON.stringify(codes));
ok(termed.size === N && joined.size === N, '300 个会话都收到 term 并重新加入', `${termed.size}/${joined.size}`);
const sent = await Promise.all(topics.map(async t => { for (let k = 0; k < 20; k++) { const r = await owner.pub(t, '之后', undefined, 3000).catch(() => null);
  if (r?.params?.seq) return { t, seq: r.params.seq }; if (r?.code === 409) await owner.sub(t).catch(() => {}); await sleep(200); } return { t }; }));
await until(() => sent.every(s => s.seq && carol.data.some(d => d.topic === s.t && d.seq === s.seq)), 10000, '恢复后实时消息').catch(() => {});
ok(sent.every(s => s.seq && carol.data.some(d => d.topic === s.t && d.seq === s.seq)), '恢复后每个会话实时收到新消息');
console.log('OBSERVE 恢复后全部实时可用', Date.now() - t0 + 'ms');
ok(!carol.closed && !owner.closed, '客户端连接未断', `carol ${carol.closed} 群主 ${owner.closed}`);
// 重连退避最长 1.6 秒，部分方向的首次重连可能晚于会话恢复。故按方向计数：每个方向最多重连一次。
await sleep(12000); const all = links(since), dirs = {}; for (const l of all) { const d = l.split(' ').slice(0, 2).join(' '); dirs[d] = (dirs[d] || 0) + 1; }
console.log('OBSERVE 恢复后 12 秒内建链', all.join(' | ') || '无');
ok(Object.values(dirs).every(n => n === 1), '每个方向最多重连一次，没有反复断链', JSON.stringify(dirs));
ok(again === 0, '没有会话重复收到 term', again);
stop = true; process.exit(bad ? 1 : 0);
