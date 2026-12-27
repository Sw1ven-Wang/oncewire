// 只断开两个节点之间的链路，第三个节点与两边都通。已确认的消息必须各存一份、没有编号冲突，恢复后三边一致。
// 用法：PROJECT=… PORT0=… node tests/cluster_pair_cut.mjs [秒=8] [节点甲=0] [节点乙=1]
import { user, group, sql, cmid, CMID, sleep, until } from './lib/tn.mjs';
import { execFileSync } from 'node:child_process';
const secs = +(process.argv[2] || 8), [A, B] = [+(process.argv[3] ?? 0), +(process.argv[4] ?? 1)];
const P = process.env.PROJECT || 'tinode-lab-cluster', port = n => `http://127.0.0.1:${+(process.env.PORT0 || 6081) + n}`;
const docker = (...a) => execFileSync('docker', a, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
docker('build', '-q', '-t', 'im-netfault', '-f', 'tests/netfault.Dockerfile', 'tests');
const ip = docker('inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', `${P}-tinode-${B}-1`);
const ipt = cmd => docker('run', '--rm', '--net', `container:${P}-tinode-${A}-1`, '--cap-add', 'NET_ADMIN', 'im-netfault', 'sh', '-c', cmd);
const c = [await user('alice', port(0)), await user('bob', port(1)), await user('carol', port(2))];
const topics = []; for (let i = 0; i < 9; i++) topics.push(await group(c[i % 3], c.filter((_, k) => k !== i % 3), `断链${i}`));
for (const x of c) { let n = 0; const todo = new Set(); (async () => { for (;;) { for (; n < x.pres.length; n++) if (x.pres[n].what === 'term') todo.add(x.pres[n].src);
  for (const t of todo) { const r = await x.sub(t).catch(() => null); if (r && r.code < 400) todo.delete(t); } await sleep(100); } })().catch(() => {}); }
let stop = false; const acked = [], stats = [0, 1, 2].map(() => ({ ok: 0, refused: 0, gap: 0, last: 0 }));
const start = Date.now();
const writer = async (k, t) => { while (!stop) { const id = cmid(), s = stats[k];
  while (true) { const r = await c[k].pub(t, '断链中', { [CMID]: id }, 1500).catch(() => null);
    if (r?.code === 202) { acked.push({ id, t, seq: r.params.seq }); s.ok++; if (s.last) s.gap = Math.max(s.gap, Date.now() - s.last); s.last = Date.now(); break; }
    s.refused++; if (r?.code === 409) await c[k].sub(t).catch(() => {}); if (Date.now() - start > (secs + 25) * 1000) return; await sleep(150); }
  await sleep(100); } };
const writers = c.flatMap((_, k) => topics.map(t => writer(k, t)));
try { await sleep(1500); ipt(`iptables -A INPUT -s ${ip} -j DROP; iptables -A OUTPUT -d ${ip} -j DROP`); await sleep(secs * 1000); } finally { ipt('iptables -F INPUT; iptables -F OUTPUT'); }
await sleep(6000); stop = true; await Promise.all(writers);
for (const [k, s] of stats.entries()) console.log(`OBSERVE 节点${k} 确认 ${s.ok} 拒绝或超时后重试 ${s.refused} 最长间隔 ${s.gap}ms`);
ok(acked.length > 0 && stats[2].ok > 0, '发送有进展', acked.length);
const rows = sql(`SELECT topic,seqid,JSON_UNQUOTE(JSON_EXTRACT(head,'$."${CMID}"')) FROM messages WHERE topic IN (${topics.map(t => `'${t}'`)})`, P).split('\n').map(l => l.split('\t'));
const byId = new Map(); for (const [t, seq, id] of rows) byId.set(id, [...(byId.get(id) || []), t + seq]);
ok(acked.every(m => byId.get(m.id)?.length === 1 && byId.get(m.id)[0] === m.t + m.seq), '每条已确认消息恰好保存一次，编号与确认一致');
const live = topics.map(t => ({ t, id: cmid() }));
for (const m of live) m.seq = (await until(async () => { const r = await c[0].pub(m.t, '恢复后', { [CMID]: m.id }, 1500).catch(() => null); return r?.code === 202 && r; }, 10000, '恢复后发送')).params.seq;
const got = await until(() => live.every(m => c.every(x => x.data.some(d => d.topic === m.t && d.seq === m.seq))), 5000, '实时').catch(() => false);
ok(got, '恢复后三个节点都实时收到新消息');
const seqs = await Promise.all(c.map(x => Promise.all(topics.map(async t => (await x.history(t)).map(d => d.seq).sort((a, b) => a - b).join()))));
ok(JSON.stringify(seqs[0]) === JSON.stringify(seqs[1]) && JSON.stringify(seqs[1]) === JSON.stringify(seqs[2]), '三个节点读到的历史一致');
process.exit(bad ? 1 : 0);
