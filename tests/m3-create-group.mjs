// 建群应答到达前后的竞态：每次操作只建一个群，用户不会被带离自己选择的页面。
// 用法：BASE=http://127.0.0.1:6060 node tests/m3-create-group.mjs
import { chromium } from 'playwright';
import { Client, sleep } from './lib/tn.mjs';
import { randomUUID } from 'node:crypto';
const base = process.env.BASE || 'http://127.0.0.1:6060';
let bad = 0; const ok = (v, m) => { console.log(v ? 'PASS' : 'FAIL', m); if (!v) bad++; };
const browser = await chromium.launch(), users = [];
const account = async fn => { const c = new Client(base); await c.connect(); const login = 'cg' + randomUUID().slice(0, 8), password = randomUUID().slice(0, 12);
  const r = await c.req('acc', { user: 'new', scheme: 'basic', secret: Buffer.from(login + ':' + password).toString('base64'), desc: { public: { fn } } });
  if (r.code >= 300) throw new Error('注册失败 ' + r.code); await c.login(login, password); users.push(c); return Object.assign(c, { login, password }); };
async function scene(name, run) {
  const me = await account('甲'), peer = await account('乙');
  await me.sub(peer.uid); await me.pub(peer.uid, '你好');
  const p = await browser.newPage({ viewport: { width: 1200, height: 760 }, locale: 'zh-CN' }); p.setDefaultTimeout(8000);
  const net = { created: 0, mode: 'hold' }; let release; const held = new Promise(r => { release = r; }); let arrived; net.arrived = new Promise(r => { arrived = r; });
  await p.routeWebSocket('**/v0/channels*', socket => { const server = socket.connectToServer(); let id;
    socket.onMessage(raw => { const { sub } = JSON.parse(raw);
      if (/^(new|nch)/.test(sub?.topic)) { net.created++; id = sub.id; if (net.mode === 'reject') return socket.send(JSON.stringify({ ctrl: { id, code: 403, text: 'permission denied', ts: new Date().toISOString() } })); }
      server.send(raw); });
    server.onMessage(raw => { const { ctrl } = JSON.parse(raw);
      if (ctrl && ctrl.id === id) { arrived(); if (net.mode === 'cut') { net.mode = ''; socket.close(); return server.close(); } if (net.mode === 'hold') return held.then(() => socket.send(raw)); }
      socket.send(raw); }); });
  await p.goto(base); await p.fill('#inputLogin', me.login); await p.fill('input[type=password]', me.password); await p.click('button[type=submit]');
  const chat = t => p.locator('#sidepanel [data-testid=contact]').filter({ has: p.locator('.contact-title', { hasText: t }) });
  await chat('乙').waitFor();
  const create = async () => { await p.getByLabel('新建会话').click(); await p.locator('a[data-id=grp]').click(); await p.fill('#new-topic-fn', '新群'); await p.keyboard.press('Enter'); };
  const groups = async () => { const c = new Client(base); await c.connect(); await c.login(me.login, me.password); const seen = [];
    c.ws.addEventListener('message', e => { for (const s of JSON.parse(e.data).meta?.sub || []) if (s.topic?.startsWith('grp')) seen.push(s.topic); });
    await c.req('sub', { topic: 'me', get: { what: 'sub' } }); await sleep(300); c.close(); return new Set(seen).size; };
  try { await run({ p, net, release, chat, create, groups, peer, say: m => ok(...m) }); } catch (e) { ok(false, name + '：' + e.message.split('\n').slice(0, 3).join(' ')); }
  await p.close();
}
const title = (p, t) => p.locator('#topic-title').filter({ hasText: t }).waitFor();
await Promise.all([
  scene('应答前打开别的会话', async ({ p, net, release, chat, create, groups, peer }) => {
    await create(); await net.arrived; await p.evaluate(u => { location.hash = '#/' + u; }, peer.uid); await title(p, '乙'); release(); await sleep(800);
    ok(p.url().includes(peer.uid) && (await p.locator('#topic-title').innerText()).includes('乙'), '应答前打开别的会话，不会被带回新群');
    await chat('新群').click(); await title(p, '新群'); await sleep(400); ok(net.created === 1 && await groups() === 1, '稍后可正常打开，只建了一个群'); }),
  scene('后退再前进', async ({ p, net, release, chat, create, groups }) => {
    await create(); await net.arrived; await p.goBack(); await sleep(200); release(); await sleep(600); await p.goForward(); await sleep(800);
    ok(net.created === 1 && await groups() === 1, '应答前后退、应答后前进，只建了一个群');
    await p.evaluate(() => { location.hash = '#/'; }); await chat('新群').click(); await title(p, '新群'); ok(await chat('新群').count() === 1, '列表中只有一个新群'); }),
  scene('建成后断线', async ({ p, net, chat, create, groups }) => {
    net.mode = 'cut'; await create(); await p.getByText('无法确认群是否已建成').waitFor(); await chat('新群').waitFor({ timeout: 20000 }); await sleep(1000);
    ok(net.created === 1 && await groups() === 1, '建成后应答丢失：给出提示，重连后不重复建群'); await chat('新群').click(); await title(p, '新群'); ok(true, '重连后能打开已建成的群'); }),
  scene('建群被拒', async ({ p, net, chat, create, groups }) => {
    net.mode = 'reject'; await create(); await p.locator('.info-box.error').waitFor(); await chat('乙').waitFor(); await sleep(300);
    ok(await p.locator('#sidepanel [data-testid=contact]').count() === 1 && !/#\/new/.test(p.url()), '建群被拒：没有残留打不开的会话');
    net.mode = ''; await create(); await title(p, '新群'); ok(net.created === 2 && await groups() === 1, '随后可重新创建'); }),
]);
for (const c of users) await c.req('del', { what: 'user', hard: true }).catch(() => {});
await browser.close(); process.exit(bad ? 1 : 0);
