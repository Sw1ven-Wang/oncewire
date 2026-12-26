// 过载后数据库只恢复到“偏慢但未超限”：保护必须逐步放开，不能一直拒绝。约 70 秒。
// 先让每次写消息慢 0.6 秒（超过 500 毫秒上限），再降到 0.3 秒并持续发送。触发器结束时删除。
// 用法：PROJECT=… BASE=… node tests/m5-recovery.mjs
import { signup, group, sleep, sql, cmid, CMID } from './lib/tn.mjs';
const base = process.env.BASE || 'http://127.0.0.1:6060', PROJECT = process.env.PROJECT || 'tinode-lab-mod';
const users = await Promise.all(Array.from({ length: 10 }, () => signup(base)));
const topics = await Promise.all(users.map(u => group(u, [], '恢复')));
const drop = () => sql('DROP TRIGGER IF EXISTS qa_slow', PROJECT);
const slow = s => { drop(); sql(`CREATE TRIGGER qa_slow BEFORE INSERT ON messages FOR EACH ROW DO SLEEP(${s})`, PROJECT); };
process.on('exit', drop);
const log = [], jobs = []; let on = true, gap = 100;
const senders = users.map(async (c, i) => { while (on) { const at = performance.now();
  jobs.push(c.req('pub', { topic: topics[i], noecho: false, head: { [CMID]: cmid() }, content: 'x' }, 40000).then(r => log.push({ at, code: r.code })));
  await sleep(gap); } });
slow(0.6); await sleep(10000); slow(0.3); const eased = performance.now(); gap = 500;
await sleep(58000); on = false; await Promise.all(senders); await Promise.all(jobs);
const per = {}; for (const l of log) { const b = Math.floor((l.at - eased) / 5000) * 5; (per[b] ||= [0, 0])[l.code === 503 ? 1 : 0]++; }
console.log('OBSERVE 降到 0.3 秒后每 5 秒 接受/拒绝', Object.entries(per).sort((a, b) => a[0] - b[0]).map(([t, p]) => `${t}s:${p.join('/')}`).join(' '));
const refused = log.some(l => l.code === 503 && l.at < eased), late = log.filter(l => l.at > eased + 45000);
const good = refused && late.length > 50 && late.every(l => l.code === 202);
console.log(good ? 'PASS' : 'FAIL', '未超限时逐步放开，45 秒后不再拒绝', `末段 ${late.length} 条`);
for (const c of users) { await c.remove(); c.close(); }
process.exit(good ? 0 : 1);
