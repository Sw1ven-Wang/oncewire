// 历史回复限额：正常客户端不受影响；超限请求得到 503，重试后补齐；不读数据的客户端被断开并留下日志，期间他人照常拉历史。
// 用法：集群 PROJECT=… PORT0=… node tests/history_limits.mjs      单机 PROJECT=… BASE=… node tests/history_limits.mjs single
import net from 'node:net';
import { randomBytes } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { user, group, sleep, API_KEY } from './lib/tn.mjs';
const single = process.argv[2] === 'single', P = process.env.PROJECT || 'tinode-lab-cluster', p0 = +(process.env.PORT0 || 6081);
const base = n => single ? process.env.BASE || 'http://127.0.0.1:6060' : `http://127.0.0.1:${p0 + n}`;
const boxes = single ? [`${P}-tinode-1`] : [0, 1, 2].map(n => `${P}-tinode-${n}-1`);
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const [alice, bob, carol] = [await user('alice', base(0)), await user('bob', base(2)), await user('carol', base(2))];
const topics = [await group(alice, [bob, carol], '大历史一'), await group(alice, [bob, carol], '大历史二')];
const body = 'x'.repeat(130700); // 整包接近 max_message_size
for (const t of topics) for (let i = 0; i < 100; i += 5) {
  const r = await Promise.all(Array.from({ length: 5 }, () => alice.pub(t, body, undefined, 15000)));
  if (r.some(c => c.code !== 202)) throw new Error('准备失败 ' + r.map(c => c.code));
}
await sleep(1000);
// 按网页的判据：ctrl.params.seqs 列出的每条都收到才算完整。
async function page(c, topic) {
  c.data.length = 0; const r = await c.req('get', { topic, what: 'data', data: { limit: 100 } }, 15000);
  return r;
}
const complete = (c, topic, r) => r.code === 208 && r.params.count === 100 && r.params.seqs.every(s => c.data.some(d => d.topic === topic && d.seq === s && d.content?.length === body.length));
for (let round = 0; round < 3; round++) {
  const t0 = Date.now(); bob.data.length = 0;
  const r = await Promise.all(topics.map(t => bob.req('get', { topic: t, what: 'data', data: { limit: 100 } }, 15000).catch(e => ({ code: e.message }))));
  ok(r.every((c, i) => complete(bob, topics[i], c)), '正常客户端同时拉两个会话，各 100 条约 128KB', r.map(c => c.code).join(), Date.now() - t0 + 'ms');
}
// 一次发出远超限额的请求：每个都要有应答，503 的重试后补齐。
{ const codes = {}; let tries = 0; bob.data.length = 0;
  const done = await Promise.all(Array.from({ length: 20 }, async (_, i) => { for (let k = 0; k < 40; k++) {
    const r = await bob.req('get', { topic: topics[i % 2], what: 'data', data: { limit: 100 } }, 15000).catch(e => ({ code: e.message }));
    tries++; codes[r.code] = (codes[r.code] || 0) + 1;
    if (r.code !== 503) return complete(bob, topics[i % 2], r); await sleep(200 + Math.random() * 400); } return false; }));
  console.log('OBSERVE 应答', JSON.stringify(codes), '共请求', tries);
  ok(codes[503] > 0 && Object.keys(codes).every(c => c === '208' || c === '503'), '超限请求只得到 503');
  ok(done.every(Boolean) && !bob.closed, '重试后全部补齐，连接未断'); }
// 不读数据的客户端。
const since = new Date().toISOString();
const url = new URL(base(2)), sock = net.connect(+url.port, url.hostname); sock.on('error', () => {}); let text = ''; sock.on('data', d => { text += d.toString('latin1'); });
await new Promise(r => sock.once('connect', r));
sock.write(`GET /v0/channels?apikey=${API_KEY} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${randomBytes(16).toString('base64')}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
const send = o => { const b = Buffer.from(JSON.stringify(o)); sock.write(Buffer.concat([b.length < 126 ? Buffer.from([0x81, 0x80 | b.length]) : Buffer.from([0x81, 0xfe, b.length >> 8, b.length & 255]), Buffer.alloc(4), b])); };
await sleep(300); send({ hi: { id: '1', ver: '0.25', ua: 'slow/1' } }); await sleep(200);
send({ login: { id: '2', scheme: 'basic', secret: Buffer.from('bob:bob123').toString('base64') } }); await sleep(500);
send({ sub: { id: '3', topic: topics[0] } }); await sleep(500);
ok(text.includes('"id":"3"'), '前提：慢客户端已订阅'); sock.pause();
for (let i = 0; i < 40; i++) send({ get: { id: 'g' + i, topic: topics[0], what: 'data', data: { limit: 100 } } });
let failed = 0, loaded = 0, slowest = 0, reason = ''; const t0 = Date.now();
while (Date.now() - t0 < 20000 && !reason) {
  const t = Date.now(), r = await page(carol, topics[1]).catch(e => ({ code: e.message })); complete(carol, topics[1], r) ? loaded++ : failed++; slowest = Math.max(slowest, Date.now() - t); await sleep(300);
  for (const b of boxes) { const l = spawnSync('docker', ['logs', '--since', since, b], { encoding: 'utf8', maxBuffer: 1 << 28 }); reason ||= (l.stdout + l.stderr).split('\n').find(x => x.includes('disconnecting a slow client')) || ''; }
}
ok(reason.includes(`uid='${bob.uid.slice(3)}'`), '慢客户端被断开并记录原因', Date.now() - t0 + 'ms', reason);
// 只有日志不算数：恢复读取后，这条连接必须真的结束。
const ended = new Promise(r => { sock.once('close', () => r(true)); setTimeout(r, 5000, false); }); sock.resume();
ok(await ended, '慢客户端的连接确实已关闭');
ok(!failed && loaded && !carol.closed && !bob.closed, '期间同节点其他用户拉大历史全部成功', `成功 ${loaded} 失败 ${failed} 最慢 ${slowest}ms`);
sock.destroy(); process.exit(bad ? 1 : 0);
