// 一个会话的历史请求再多，也不得断开节点间链路：同节点其他会话不应收到 term，实时收发不中断。
import { user, group, sleep } from './lib/tn.mjs';
const port = n => `http://127.0.0.1:${+(process.env.PORT0 || 6081) + n}`;
let bad = 0; const ok = (v, ...m) => { console.log(v ? 'PASS' : 'FAIL', ...m); if (!v) bad++; };
const [alice, bob, carol] = [await user('alice', port(0)), await user('bob', port(2)), await user('carol', port(2))];
const busy = await group(alice, [bob], '历史压力'), other = []; for (let i = 0; i < 5; i++) other.push(await group(alice, [carol], `旁观${i}`));
for (let i = 0; i < 12; i++) await Promise.all(Array.from({ length: 10 }, (_, k) => alice.pub(busy, 'x'.repeat(200) + (i * 10 + k))));
await sleep(500); const m = carol.pres.length;
const REQ = +(process.env.REQ || 10);
const r = await Promise.all(Array.from({ length: REQ }, () => bob.req('get', { topic: busy, what: 'data', data: { limit: 1024 } }, 8000).catch(e => ({ code: e.message }))));
console.log('OBSERVE 并发历史请求', REQ, '应答', r.map(x => x.code).join());
const sent = await Promise.all(other.map(t => alice.pub(t, '旁观消息').catch(e => ({ code: e.message })))); await sleep(2500);
const terms = carol.pres.slice(m).filter(p => p.what === 'term').length;
ok(!terms, '无关会话没有被断开', `term ${terms}/5`);
ok(sent.every((s, i) => s.params?.seq && carol.data.some(d => d.topic === other[i] && d.seq === s.params.seq)), '无关会话实时消息不中断', sent.map(s => s.code).join());
process.exit(bad ? 1 : 0);
