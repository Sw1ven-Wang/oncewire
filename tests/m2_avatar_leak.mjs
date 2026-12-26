// 私有附件不得借“资料附件”公开：群成员把群内他人上传的文件关联到自己的资料后，非成员仍必须 404。
// 对照：上传者把自己的文件设为头像（public.photo.ref）后，任何登录用户可读。
import { user, group, API_KEY } from './lib/tn.mjs';
const B = process.env.BASE || 'http://127.0.0.1:6060';
let bad = 0; const ok = (n, v, x = '') => { console.log(v ? 'PASS' : 'FAIL', n, x); if (!v) bad++; };
const [alice, bob, dave] = await Promise.all(['alice', 'bob', 'dave'].map(n => user(n, B)));
const H = u => ({ 'X-Tinode-APIKey': API_KEY, 'X-Tinode-Auth': 'Token ' + u.token });
const upload = async (u, topic) => { const fd = new FormData(); fd.set('id', '1'); fd.set('topic', topic); fd.set('file', new Blob([Buffer.from('fake-' + Math.random())], { type: 'image/png' }), 'a.png');
  return (await (await fetch(B + '/v0/file/u/', { method: 'POST', headers: H(u), body: fd })).json()).ctrl.params.url; };
const get = async (u, url) => (await fetch(B + url, { headers: H(u) })).status;
const g = await group(alice, [bob], '头像越权');
const secret = await upload(alice, g);
const p = await alice.req('pub', { topic: g, content: '私有附件' }, 5000, { attachments: [secret] });
ok('前提：成员可读、非成员不可读', p.code === 202 && await get(bob, secret) === 200 && await get(dave, secret) === 404);
await bob.sub('me'); const m = await bob.req('get', { topic: 'me', what: 'desc' }); const old = m.desc?.public || { fn: 'Bob' };
const put = (u, pub, url) => u.req('set', { topic: 'me', desc: { public: pub } }, 5000, { attachments: [url] });
try {
  let r = await put(bob, { ...old, note: 'x' + Date.now() }, secret);
  ok('仅声明引用、不放入头像：非成员仍 404', await get(dave, secret) === 404, `set=${r.code}`);
  r = await put(bob, { ...old, photo: { type: 'png', ref: secret } }, secret);
  ok('把他人文件放入头像字段：非成员仍 404', await get(dave, secret) === 404, `set=${r.code}`);
  const own = await upload(bob, 'me'); r = await put(bob, { ...old, photo: { type: 'png', ref: own } }, own);
  ok('对照：本人上传的头像所有登录用户可读', r.code < 300 && await get(dave, own) === 200, `set=${r.code}`);
} finally { await bob.req('set', { topic: 'me', desc: { public: old } }); }
process.exit(bad ? 1 : 0);
