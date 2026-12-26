// 大消息历史 + 不读数据的客户端：节点内存须有界，不得重启，其他会话不得中断。
// 用法：PROJECT=… PORT0=… node tests/cluster_history_memory.mjs [并发=40]
import net from 'node:net';
import { randomBytes } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { user, group, sleep, API_KEY } from './lib/tn.mjs';
const REQ = +(process.argv[2] || 40), P = process.env.PROJECT || 'tinode-lab-cluster', p0 = +(process.env.PORT0 || 6081), url = n => `http://127.0.0.1:${p0 + n}`;
const docker = (...a) => execFileSync('docker', a, { encoding: 'utf8' });
const box = n => `${P}-tinode-${n}-1`, state = n => docker('inspect', '-f', '{{.State.Running}} {{.State.OOMKilled}} {{.State.StartedAt}}', box(n)).trim();
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const [alice, bob, carol] = [await user('alice', url(0)), await user('bob', url(2)), await user('carol', url(2))];
const big = await group(alice, [bob], '大历史'), other = await group(alice, [carol], '旁观');
const body = 'x'.repeat(120000);
for (let i = 0; i < 100; i += 5) await Promise.all(Array.from({ length: 5 }, () => alice.pub(big, body, undefined, 15000)));
bob.close(); await sleep(500);
const before = [0, 1, 2].map(state);
// 原始 TCP 上的最小 WebSocket 客户端：登录、订阅后停止读取，再并发请求历史。
const sock = net.connect(p0 + 2, '127.0.0.1'); let text = ''; sock.on('error', () => {}); sock.on('data', d => { text += d.toString('latin1'); });
await new Promise(r => sock.once('connect', r));
sock.write(`GET /v0/channels?apikey=${API_KEY} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${randomBytes(16).toString('base64')}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
const send = o => { const b = Buffer.from(JSON.stringify(o)), h = b.length < 126 ? Buffer.from([0x81, 0x80 | b.length]) : Buffer.from([0x81, 0xfe, b.length >> 8, b.length & 255]); sock.write(Buffer.concat([h, Buffer.alloc(4), b])); };
await sleep(300); send({ hi: { id: '1', ver: '0.25', ua: 'slow/1' } }); await sleep(200);
send({ login: { id: '2', scheme: 'basic', secret: Buffer.from('bob:bob123').toString('base64') } }); await sleep(500);
send({ sub: { id: '3', topic: big } }); await sleep(700);
const subbed = /"id":"3"[^}]*"code":200/.test(text) || /"code":200[^}]*"id":"3"/.test(text) || text.includes('"id":"3"');
sock.pause();
for (let i = 0; i < REQ; i++) send({ get: { id: 'g' + i, topic: big, what: 'data', data: { limit: 100 } } });
const peak = [0, 0, 0]; const t0 = Date.now();
while (Date.now() - t0 < 20000) { try { docker('stats', '--no-stream', '--format', '{{.Name}} {{.MemUsage}}', box(0), box(2)).trim().split('\n').forEach(l => { const [name, v] = l.split(' '), n = +name.match(/tinode-(\d)-1$/)[1], mb = parseFloat(v) * (/GiB/.test(v) ? 1024 : /KiB/.test(v) ? 1 / 1024 : 1); peak[n] = Math.max(peak[n], mb); }); } catch {} await sleep(100); }
const after = [0, 1, 2].map(state);
console.log('OBSERVE 订阅成功', subbed, '并发', REQ, '内存峰值 MB', '主节点', peak[0].toFixed(0), '接入节点', peak[2].toFixed(0));
ok(subbed, '前提：慢客户端已订阅');
ok(before.every((s, i) => s === after[i]), '没有节点退出或被内存上限杀死', JSON.stringify(after));
const r = await alice.pub(other, '旁观').catch(e => ({ code: e.message })); await sleep(1000);
ok(r.params?.seq && carol.data.some(d => d.topic === other && d.seq === r.params.seq), '无关会话仍实时收到消息', r.code);
sock.destroy(); process.exit(bad ? 1 : 0);
