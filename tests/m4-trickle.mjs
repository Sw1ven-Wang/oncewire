// 读得很慢但一直在读的客户端：发送队列会满，单次写入却不会超时。约 60 秒，不判断对错，只记录行为。
// 设 STALL=8 则改为完全停读 8 秒后恢复：短于写超时（10 秒），足以填满原版的队列。
// 用法：BASE=… [KBPS=1500 | STALL=8] node tests/m4-trickle.mjs      可用于任何版本
import net from 'node:net';
import { randomBytes } from 'node:crypto';
import { signup, group, sleep, API_KEY } from './lib/tn.mjs';
const base = process.env.BASE || 'http://127.0.0.1:6060', KBPS = +(process.env.KBPS || 1500), STALL = +(process.env.STALL || 0);
const all = await Promise.all(Array.from({ length: 9 }, () => signup(base))), victim = await signup(base);
const topic = await group(all[0], [...all.slice(1), victim], '慢读'); victim.close();
const url = new URL(base), sock = net.connect(+url.port, url.hostname), got = new Set(); let tail = '', closed = 0; const t0 = Date.now();
sock.on('error', () => {}); sock.on('close', () => { closed = Date.now() - t0; });
await new Promise(r => sock.once('connect', r));
sock.write(`GET /v0/channels?apikey=${API_KEY} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${randomBytes(16).toString('base64')}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
const send = o => { const b = Buffer.from(JSON.stringify(o)); sock.write(Buffer.concat([b.length < 126 ? Buffer.from([0x81, 0x80 | b.length]) : Buffer.from([0x81, 0xfe, b.length >> 8, b.length & 255]), Buffer.alloc(4), b])); };
// 正文开头是 #编号#，只统计编号。
const feed = d => { tail = (tail + d.toString('latin1')); for (const m of tail.matchAll(/#(\d+)#/g)) got.add(+m[1]); tail = tail.slice(-20); };
let budget = Infinity; sock.pause();
const flow = () => { clearInterval(reader); sock.on('data', feed); sock.resume(); }; // 全速读取
const reader = setInterval(() => { let n = budget; while (n > 0) { const d = sock.read(Math.min(n, sock.readableLength || 1)); if (!d) break; n -= d.length; feed(d); } }, 50);
await sleep(300); send({ hi: { id: '1', ver: '0.25', ua: 'trickle/1' } }); await sleep(200);
send({ login: { id: '2', scheme: 'basic', secret: Buffer.from(victim.secret).toString('base64') } }); await sleep(500);
send({ sub: { id: '3', topic } }); await sleep(500); budget = STALL ? 0 : KBPS * 1024 / 20;
if (STALL) setTimeout(flow, STALL * 1000);
let sent = 0; const load = async (count, size) => { await Promise.all(all.map(async c => { const jobs = []; for (let k = 0; k < count; k++) { jobs.push(c.req('pub', { topic, noecho: false, content: `#${sent++}#` + 'x'.repeat(size) }, 20000)); await sleep(125); } await Promise.all(jobs); })); };
await load(36, 125000); await load(110, 20);
if (!STALL) flow(); for (let last = -1, quiet = Date.now(); !closed && Date.now() - quiet < 5000; await sleep(200)) if (got.size !== last) { last = got.size; quiet = Date.now(); }
await sleep(300); const before = got.size;
if (!closed) { await all[0].req('pub', { topic, noecho: false, content: `#${sent++}#` }); await sleep(1500); } // 恢复正常后还能收到新消息吗
console.log('OBSERVE', JSON.stringify({ ...(STALL ? { 停读秒: STALL } : { 读取速度KBps: KBPS }), 已保存: sent, 收到: got.size, 缺少: sent - got.size, 连接: closed ? `已断开（${closed} ms）` : '仍然打开', 恢复后收到新消息: closed ? '不适用' : got.size > before }));
clearInterval(reader); sock.destroy(); for (const c of all) c.close(); process.exit(0);
