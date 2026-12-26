// 集群“灰色故障”：节点没有退出，但卡住或节点间断网。
//   stall      docker pause 受害节点 8 秒：健康节点之间的收发不得受影响
//   none       对照：不注入故障，全部必须通过
//   drop <秒>  网络黑洞：集群端口(12000)静默丢包
//   cut <秒>   集群端口连接被重置，进程与客户端连接保持；恢复后受害节点上的客户端不重连也必须恢复实时收发
// 用法：node tests/cluster_partition.mjs none | stall | drop 5 | cut 1 | cut 5
import { user, group, sql, cmid, CMID, sleep } from './lib/tn.mjs';
import { execFileSync } from 'node:child_process';
const mode = process.argv[2], secs = +(process.argv[3] || 8), P = process.env.PROJECT || 'tinode-lab-cluster';
const port = n => `http://127.0.0.1:${+(process.env.PORT0 || 6081) + n}`, V = 2, box = `${P}-tinode-${V}-1`;
const docker = (...a) => execFileSync('docker', a, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const [alice, bob, carol] = [await user('alice', port(0)), await user('bob', port(1)), await user('carol', port(V))];
// 20 个会话由节点 0 承载，每个都有受害节点上的在线成员；超过 15 个以覆盖代理协程池耗尽。
const N = 20, topics = []; for (let i = 0; i < N; i++) topics.push(await group(alice, [bob, carol], `灰障${i}`));
for (const c of [alice, bob, carol]) { let n = 0; const todo = new Set(); (async () => { for (;;) { for (; n < c.pres.length; n++) if (c.pres[n].what === 'term') todo.add(c.pres[n].src);
  for (const t of todo) { const r = await c.sub(t).catch(() => null); if (r && r.code < 400) todo.delete(t); } await sleep(100); } })(); }
const got = (c, t, s) => c.data.some(d => d.topic === t && d.seq === s);
// 同编号重试直到确认
async function send(c, t, text, limit) { const id = cmid(), t0 = Date.now(); while (Date.now() - t0 < limit) {
  const r = await c.pub(t, text, { [CMID]: id }, 1500).catch(() => null); if (r?.code === 202 && r.params?.seq) return { t, seq: r.params.seq, ms: Date.now() - t0 };
  if (r?.code === 409) await c.sub(t).catch(() => {}); await sleep(200); } return { t, ms: limit, fail: true }; }
const IPT = (...a) => docker('run', '--rm', '--net', `container:${box}`, '--cap-add', 'NET_ADMIN', 'im-netfault', ...a);
const undo = () => { if (mode === 'none') return; try { mode === 'stall' ? docker('unpause', box) : IPT('sh', '-c', 'iptables -F INPUT; iptables -F OUTPUT'); } catch {} };
if (mode === 'cut' || mode === 'drop') docker('build', '-q', '-t', 'im-netfault', '-f', 'tests/netfault.Dockerfile', 'tests');
await Promise.all(topics.map(t => send(alice, t, '预热', 5000))); await sleep(500);
try {
  if (mode === 'stall') docker('pause', box);
  else if (mode !== 'none') IPT('sh', '-c', (mode === 'cut' ? 'for d in sport dport; do iptables -A INPUT -p tcp --$d 12000 -j REJECT --reject-with tcp-reset; done' : 'for c in INPUT OUTPUT; do for d in sport dport; do iptables -A $c -p tcp --$d 12000 -j DROP; done; done'));
  const t0 = Date.now(), during = [];
  for (let r = 0; r < 3; r++) during.push(...await Promise.all(topics.map(t => send(alice, t, `故障中${r}`, 4000))));
  const failed = during.filter(x => x.fail).length, worst = Math.max(...during.map(x => x.ms)); await sleep(300);
  ok(!failed, '故障期间健康节点发送全部确认', `失败 ${failed}/${during.length} 最慢 ${worst}ms`);
  const miss = during.filter(x => !x.fail && !got(bob, x.t, x.seq)).length;
  ok(!miss, '故障期间健康节点 bob 实时收到', `漏 ${miss}`);
  // 切换完成前短暂 503 合理；允许重试，但 5 秒内必须成功。
  const j0 = Date.now(); let j, d; while (Date.now() - j0 < 5000 && j?.code !== 200) { try { d ||= await user('dave', port(0)); j = await d.req('sub', { topic: 'me' }, 1500); } catch (e) { j = { code: e.message }; } if (j.code !== 200) await sleep(200); }
  ok(j.code === 200, '故障期间健康节点 5 秒内可登录并加入会话', j.code, Date.now() - j0 + 'ms');
  await sleep(Math.max(0, secs * 1000 - (Date.now() - t0)));
} finally { undo(); }
await sleep(6000);
const after = await Promise.all(topics.map(t => send(alice, t, '恢复后', 8000)));
await sleep(1500);
ok(!after.some(x => x.fail), '恢复后发送全部确认', after.filter(x => x.fail).length);
const deaf = after.filter(x => !x.fail && !got(carol, x.t, x.seq)).length;
ok(!carol.closed, '受害节点上的客户端连接未断'); ok(!deaf, '恢复后受害节点上的 carol 无需重连即可实时收到', `收不到的会话 ${deaf}/${N}`);
const back = await Promise.all(topics.slice(0, 6).map(t => send(carol, t, 'carol 发', 8000)));
ok(!back.some(x => x.fail), '恢复后 carol 可发送', `失败 ${back.filter(x => x.fail).length}`);
console.log('OBSERVE carol 收到 term', carol.pres.filter(p => p.what === 'term').length);
process.exit(bad ? 1 : 0);
