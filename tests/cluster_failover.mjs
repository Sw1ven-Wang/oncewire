// 集群故障：客户端连在两个存活节点上，杀死/快速重启第三个节点，期间持续以“同编号重试”发送。
// 判据：每条编号最终得到带 seq 的 202；库中每编号恰好一行；重新拉历史后两端集合一致且无重复。
// 用法：node tests/cluster_failover.mjs <kill|restart> [victim=2]
import { user, group, sql, cmid, CMID, sleep } from './lib/tn.mjs';
import { execFileSync } from 'node:child_process';
const mode = process.argv[2] || 'kill', victim = +(process.argv[3] ?? 2);
const P = process.env.PROJECT || 'tinode-lab-cluster'; const port = n => `http://127.0.0.1:${+(process.env.PORT0 || 6081) + n}`;
const [n1, n2] = [0, 1, 2].filter(n => n !== victim);
const docker = (...a) => execFileSync('docker', a, { stdio: 'pipe' });
const a = await user('alice', port(n1)), b = await user('bob', port(n2));
// 新群由创建者所在节点承载（genLocalTopicName），所以必须经 victim 建群，故障才会命中。
const maker = await user('carol', port(victim));
const topics = []; 
// 上次故障后首个跨节点请求可能被丢弃（原版缺陷，M4 处理），准备阶段先预热每条链路。
for (let k = 0; k < 4; k++) { try { await group(maker, [a, b], '预热'); break; } catch (e) { console.log('OBSERVE 预热失败', e.message); } }
for (let i = 0; i < 6; i++) topics.push(await group(maker, [a, b], `故障${i}`));
// 按协议处理 {pres term}：订阅已失效，重新加入（带重试）。
for (const c of [a, b]) { let n = 0; c.termed = new Set(); (async () => { for (;;) { for (; n < c.pres.length; n++) if (c.pres[n].what === 'term') c.termed.add(c.pres[n].src);
  for (const t of c.termed) { const r = await c.sub(t).catch(() => null); if (r && r.code < 400) c.termed.delete(t); } await sleep(100); } })(); }
const sent = []; let codes = {}; let worst = 0; const stuck = [];
const LIMIT = +(process.env.LIMIT || 10000);
async function send(t, i) {
  if (stuck.includes(t)) return;
  const id = cmid(), t0 = Date.now(); let resub = 0;
  for (let k = 0; Date.now() - t0 < LIMIT; k++) {
    let r; try { r = await a.pub(t, `m${i}`, { [CMID]: id }, 1500); } catch (e) { r = { code: a.closed ? 'closed' : 'timeout' }; }
    codes[r.code] = (codes[r.code] || 0) + 1;
    if (r.code === 202 && r.params?.seq) { sent.push({ t, id, seq: r.params.seq }); worst = Math.max(worst, Date.now() - t0); return resub; }
    if (r.code === 409) { resub++; await a.sub(t).catch(() => {}); }
    await sleep(Math.min(200 * 2 ** k, 2000));
  }
  stuck.push(t);
}
await Promise.all(topics.map(t => send(t, 'pre')));
console.log(mode, 'node', victim, '; clients on', n1, n2);
docker(mode === 'kill' ? 'kill' : 'restart', ...(mode === 'kill' ? [] : ['-t', '0']), `${P}-tinode-${victim}-1`);
const tEvent = Date.now();
for (let round = 0; round < 3; round++) { await Promise.all(topics.map(t => send(t, round))); await sleep(500); }
console.log('codes', codes, 'slowest send ms', worst, 'stuck topics', new Set(stuck).size, 'elapsed', Date.now() - tEvent);
if (mode === 'kill') docker('start', `${P}-tinode-${victim}-1`);
let bad = new Set(stuck).size;
const seen = {}; for (const p of a.pres) if (p.what === 'term' || p.what === 'gone') seen[p.what] = (seen[p.what] || 0) + 1; console.log('OBSERVE 客户端收到的重新加入通知', seen);
if (Object.keys(codes).every(c => c === '202') && worst < 100) { console.log('FAIL 故障未命中被测会话，本次结果无效'); bad++; }
const rows = sql(`SELECT JSON_UNQUOTE(JSON_EXTRACT(head,'$."${CMID}"')),COUNT(*) FROM messages WHERE topic IN (${topics.map(t => `'${t}'`)}) GROUP BY 1`, P).split('\n').map(l => l.split('\t'));
const per = Object.fromEntries(rows.map(([k, n]) => [k, +n]));
const miss = sent.filter(s => per[s.id] !== 1); console.log(miss.length ? 'FAIL' : 'PASS', '已确认消息每编号恰一行', sent.length, '异常', miss.length); bad += miss.length;
await sleep(2500);
const b2 = await user('bob', port(n1)); let diff = 0, liveMiss = 0;
for (const t of topics) {
  let s, h = []; for (let k = 0; k < 4; k++) { s = await b2.sub(t).catch(() => 0); h = s ? await b2.history(t).catch(() => []) : []; if (h.length) break; console.log('  OBSERVE 拉历史需重试', t, s.code); await sleep(500); } const want = sent.filter(x => x.t === t).map(x => x.seq).sort((x, y) => x - y).join();
  const got = h.map(d => d.seq).sort((x, y) => x - y).join(); if (got !== want) { diff++; console.log('  diff', t, s.code, 'want', want, 'got', got); }
  const live = new Set(b.data.filter(d => d.topic === t).map(d => d.seq)); liveMiss += want.split(',').filter(x => !live.has(+x)).length;
}
console.log(diff ? 'FAIL' : 'PASS', '重新接入后历史与已确认集合一致，不一致会话', diff); bad += diff;
console.log('OBSERVE 未重连的 bob 实时漏收条数', liveMiss, '（需靠补拉修复）');
console.log(stuck.length ? 'FAIL' : 'PASS', '每条在时限内得到确认 ' + LIMIT + 'ms');
process.exit(bad ? 1 : 0);
