// 一个不读数据的连接：其他客户端延迟正常、逐条收齐；它被整条断开并计数；重连后补齐，内容逐条一致；连接数回到原值。
// 用法：单机 PROJECT=… BASE=… node tests/m4-slow-client.mjs      集群 PROJECT=… PORT0=… node tests/m4-slow-client.mjs cluster
import net from 'node:net';
import { randomBytes } from 'node:crypto';
import { Client, signup, group, sleep, until, metrics, compose, quantile, API_KEY } from './lib/tn.mjs';
const mode = process.argv[2] === 'cluster' ? 'cluster' : 'mod', p0 = +(process.env.PORT0 || 6081);
const base = n => mode === 'mod' ? process.env.BASE || 'http://127.0.0.1:6060' : `http://127.0.0.1:${p0 + n % 3}`;
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const slowCount = m => m['slow_client_disconnects_total{reason="queue_full"}'] + m['slow_client_disconnects_total{reason="write_timeout"}'];

const began = new Date().toISOString(), before = metrics(mode);
const all = await Promise.all(Array.from({ length: 9 }, (_, i) => signup(base(i))));
const victim = await signup(base(1));
const topic = await group(all[0], [...all.slice(1), victim], '慢连接'); victim.close();
const last = c => c.data.filter(d => d.topic === topic).length;

// 每个账号每秒 8 条，低于限速；共 72 条/秒。记录确认与到达其他客户端的耗时。
let sent = 0; const sentAt = new Map(), codes = {};
for (const c of all) { const push = c.data.push.bind(c.data); c.data.push = d => { d.took = performance.now() - sentAt.get(d.content.split('|')[0]); return push(d); }; }
async function load(count, size) {
  const acks = [], from = all.map(c => c.data.length);
  await Promise.all(all.map(async (c, i) => {
    await sleep(i * 14); const jobs = [];
    for (let k = 0; k < count; k++) {
      const n = 'n' + sent++, t = performance.now(); sentAt.set(n, t);
      jobs.push(c.req('pub', { topic, noecho: false, content: n + '|' + 'x'.repeat(size) }, 15000).then(r => { codes[r.code] = (codes[r.code] || 0) + 1; acks.push(performance.now() - t); }));
      await sleep(125);
    }
    await Promise.all(jobs);
  }));
  const want = all.length * count;
  await until(() => all.every((c, i) => c.data.length - from[i] >= want), 15000, '全部送达').catch(() => {});
  const got = all.flatMap((c, i) => c.data.slice(from[i]).map(d => d.took));
  return { 确认P95: +quantile(acks, .95).toFixed(1), 接收P95: +quantile(got, .95).toFixed(1), 接收最大: +Math.max(...got).toFixed(1) };
}
await sleep(500);
const normal = await load(40, 20); console.log('OBSERVE 小消息对照，未接入慢端，填充 20 字节（毫秒）', JSON.stringify(normal));
const baselineBig = await load(28, 125000);
console.log('OBSERVE 大消息对照，未接入慢端，填充 125000 字节（毫秒）', JSON.stringify(baselineBig));

const url = new URL(base(1)), sock = net.connect(+url.port, url.hostname); let text = ''; sock.on('error', () => {}); sock.on('data', d => { text = (text + d.toString('latin1')).slice(-1e6); });
await new Promise(r => sock.once('connect', r));
sock.write(`GET /v0/channels?apikey=${API_KEY} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${randomBytes(16).toString('base64')}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
const send = o => { const b = Buffer.from(JSON.stringify(o)); sock.write(Buffer.concat([b.length < 126 ? Buffer.from([0x81, 0x80 | b.length]) : Buffer.from([0x81, 0xfe, b.length >> 8, b.length & 255]), Buffer.alloc(4), b])); };
await sleep(300); send({ hi: { id: '1', ver: '0.25', ua: 'slow/1' } }); await sleep(200);
send({ login: { id: '2', scheme: 'basic', secret: Buffer.from(victim.secret).toString('base64') } }); await sleep(500);
send({ sub: { id: '3', topic } }); await sleep(500);
ok(text.includes('"id":"3"'), '前提：慢客户端已订阅'); const known = last(all[0]);
const seen = metrics(mode); sock.pause();

// 大消息（约 31 MB）先塞满网络缓冲，内核与 docker-proxy 合计可吸收约 20 MB；小消息再填满发送队列。
const t0 = Date.now(), big = await load(28, 125000); console.log('OBSERVE 大消息阶段，慢端停读，填充 125000 字节（毫秒，仅观察）', JSON.stringify(big));
const during = await load(110, 20); console.log('OBSERVE 小消息阶段，慢端停读后，填充 20 字节（毫秒）', JSON.stringify(during), `用时 ${Date.now() - t0}ms`);
ok(Object.keys(codes).join() === '202', '全部消息已保存', JSON.stringify(codes));
ok(all.every(c => !c.closed && last(c) === sent && c.data.every((d, i) => !i || d.seq === c.data[i - 1].seq + 1)), `正常客户端各收到 ${sent} 条，编号连续、顺序一致`);
ok(during.接收P95 < Math.max(100, normal.接收P95 * 3), '小消息接收 P95', `${normal.接收P95} → ${during.接收P95}ms，阈值 < ${Math.max(100, normal.接收P95 * 3)}ms`);

const after = await until(() => { const m = metrics(mode); return slowCount(m) > slowCount(seen) && m; }, 12000, '断开慢连接').catch(() => null);
ok(after && slowCount(after) === slowCount(seen) + 1, '慢连接被断开并计数一次', after && ['queue_full', 'write_timeout'].filter(r => after[`slow_client_disconnects_total{reason="${r}"}`] > seen[`slow_client_disconnects_total{reason="${r}"}`]).join());
const line = compose(mode, 'logs', '--no-log-prefix', '--since', began).split('\n').filter(l => l.includes('disconnecting a slow client') && l.includes(victim.uid.slice(3)));
ok(line.length === 1 && /reason=\w+ queue=\d+ sid=/.test(line[0]) && !line[0].includes('xxx'), '日志有一行原因、队列长度，不含正文', line[0]);
const ended = new Promise(r => { sock.once('close', () => r(true)); setTimeout(r, 8000, false); }); sock.resume();
ok(await ended, '慢连接确实已关闭');

// 像网页一样重连，从最后见到的编号起按页补齐。
const back = new Client(base(2), 'back'); back.remove = victim.remove.bind(back); await back.connect();
await back.req('login', { scheme: 'basic', secret: Buffer.from(victim.secret).toString('base64') }); await back.sub(topic);
const got = new Map(), first = all[0].data[known - 1].seq, top = all[0].data.at(-1).seq;
for (let s = first + 1; s <= top; s += 100) for (const d of await back.history(topic, { since: s, before: Math.min(s + 100, top + 1), limit: 100 })) got.set(d.seq, d.content);
const missed = all[0].data.slice(known);
ok(got.size === missed.length && missed.every(d => got.get(d.seq) === d.content), `重连后补齐 ${got.size} 条，内容逐条一致`);

for (const c of all.slice(1)) await c.remove(); await back.remove(); await all[0].remove(); for (const c of [...all, back]) c.close();
const end = await until(() => { const m = metrics(mode); return m.live_sessions === before.live_sessions && m; }, 15000, '连接回收').catch(() => metrics(mode));
ok(end.live_sessions === before.live_sessions, '连接数回到原值', `${before.live_sessions} → ${end.live_sessions}`, `协程 ${before.goroutines} → ${end.goroutines}`);
process.exit(bad ? 1 : 0);
