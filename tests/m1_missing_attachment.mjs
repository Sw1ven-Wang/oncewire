// 引用已不存在的附件：旧客户端（无编号）应照常发出；有编号应得到确定失败 422，且无部分写入。
import { user, group, sql, cmid, CMID, API_KEY } from './lib/tn.mjs';
const a = await user('alice'), b = await user('bob'); const g = await group(a, [b], '缺附件');
const extra = { attachments: ['/v0/file/s/AAAAAAAAAAE.bin'] };
const send = head => { const id = 'x' + Math.random(); return new Promise(ok => { a.pending.set(id, { ok, rej: ok }); a.ws.send(JSON.stringify({ pub: { id, topic: g, content: '附件', ...(head && { head }) }, extra })); setTimeout(() => ok({ code: 'timeout' }), 5000); }); };
const st = () => sql(`SELECT CONCAT((SELECT COUNT(*) FROM messages WHERE topic='${g}'),'/',(SELECT seqid FROM topics WHERE name='${g}'))`);
const r1 = await send(); const s1 = st(); const r2 = await send({ [CMID]: cmid() }); const s2 = st();
const ok1 = r1.code === 202 && s1 === '1/1', ok2 = r2.code === 422 && r2.params?.what === 'attachment' && s2 === s1;
console.log(ok1 ? 'PASS' : 'FAIL', '无编号', r1.code, r1.text, 'rows/seq', s1);
console.log(ok2 ? 'PASS' : 'FAIL', '有编号', r2.code, r2.text, 'rows/seq', s2);
process.exit(ok1 && ok2 ? 0 : 1);
