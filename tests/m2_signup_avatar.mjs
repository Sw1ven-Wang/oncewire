// 注册时上传的头像（未登录，topic=newacc）在注册成功后应对登录用户可读；他人的私有文件仍不得借注册公开。
import { Client, user, API_KEY } from './lib/tn.mjs';
const B = process.env.BASE || 'http://127.0.0.1:6060';
let bad = 0; const ok = (n, v, x = '') => { console.log(v ? 'PASS' : 'FAIL', n, x); if (!v) bad++; };
const up = async (topic, token) => { const fd = new FormData(); fd.set('id', '1'); fd.set('topic', topic); fd.set('file', new Blob([Buffer.from('avatar' + Math.random())], { type: 'image/png' }), 'a.png');
  return (await (await fetch(B + '/v0/file/u/', { method: 'POST', headers: { 'X-Tinode-APIKey': API_KEY, ...(token && { 'X-Tinode-Auth': 'Token ' + token }) }, body: fd })).json()).ctrl; };
const signup = async url => { const c = new Client(B, 'n'); await c.connect(); const n = 'qa' + Date.now().toString(36) + Math.floor(Math.random() * 1e4);
  const r = await c.req('acc', { user: 'new', scheme: 'basic', secret: Buffer.from(`${n}:${n}123`).toString('base64'), login: false, tags: [], desc: { public: { fn: '验收' + n, photo: { type: 'png', ref: url } } } }, 5000, { attachments: [url] }); c.close(); return r; };
const dave = await user('dave', B), alice = await user('alice', B);
const get = async (u, url) => (await fetch(B + url, { headers: { 'X-Tinode-APIKey': API_KEY, 'X-Tinode-Auth': 'Token ' + u.token } })).status;
const a = await up('newacc'); ok('未登录可为注册上传头像', a?.code === 200, a?.code);
const r = await signup(a.params.url); ok('注册成功', r.code < 300, r.code + ' ' + r.text);
ok('注册头像对登录用户可读', await get(dave, a.params.url) === 200);
const priv = (await up('me', alice.token)).params.url; await signup(priv);
ok('他人已上传的文件不能借注册公开', await get(dave, priv) === 404);
process.exit(bad ? 1 : 0);
