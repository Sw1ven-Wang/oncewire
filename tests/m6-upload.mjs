// T13 网页大文件上传：断线、暂停、刷新后重选同一文件、切换会话、换账号、移出群、取消。
// 用法：BASE=http://127.0.0.1:6060 [SHOTS=目录] node tests/m6-upload.mjs
import { chromium } from 'playwright';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { API_KEY, Client, group, sleep, until } from './lib/tn.mjs';
const base = process.env.BASE || 'http://127.0.0.1:6060', shots = process.env.SHOTS;
let bad = 0; const ok = (v, m) => { console.log(v ? 'PASS' : 'FAIL', m); if (!v) bad++; };
const dir = mkdtempSync(join(tmpdir(), 'm6-')), browser = await chromium.launch(), users = [];
const sha = b => createHash('sha256').update(b).digest('hex');
const make = (name, size) => { const data = randomBytes(size), path = join(dir, randomUUID().slice(0, 6) + '-' + name); writeFileSync(path, data); return { path, name: path.split('/').pop(), data }; };
const account = async fn => { const c = new Client(base); await c.connect(); const login = 'up' + randomUUID().slice(0, 8), password = randomUUID().slice(0, 12);
  const r = await c.req('acc', { user: 'new', scheme: 'basic', secret: Buffer.from(login + ':' + password).toString('base64'), desc: { public: { fn } } });
  if (r.code >= 300) throw new Error('注册失败 ' + r.code); await c.login(login, password); users.push(c); return Object.assign(c, { login, password }); };
const signIn = async (p, c) => { await p.fill('#inputLogin', c.login); await p.fill('input[type=password]', c.password); const keep = p.locator('#save-token'); if ((await keep.innerText()).trim() === 'check_box_outline_blank') await keep.click(); await p.click('button[type=submit]'); await p.locator('#sidepanel [data-testid=contact]').first().waitFor(); };
const files = (peer, topic) => peer.data.filter(d => d.topic === topic && d.content?.ent?.some(e => e.tp === 'EX'));
const ref = d => d.content.ent.find(e => e.tp === 'EX').data;
const download = async (c, url) => { const r = await fetch(new URL(url, base), { headers: { 'X-Tinode-APIKey': API_KEY, 'X-Tinode-Auth': 'Token ' + c.token } }); return { code: r.status, data: Buffer.from(await r.arrayBuffer()) }; };

async function scene(name, run) {
  const me = await account('甲'), peer = await account('乙'), other = await account('丙');
  const topic = await group(me, [peer], '资料群'); await me.sub(other.uid); await me.pub(other.uid, '你好');
  await peer.pub(topic, '请把方案发我');
  const ctx = await browser.newContext({ viewport: { width: 1200, height: 760 }, locale: 'zh-CN' }), p = await ctx.newPage(); p.setDefaultTimeout(10000);
  // gate(n)：放行返回 true；返回 'cut' 模拟断线；返回 Promise 则等待。
  const net = { puts: [], done: [], created: 0, deleted: 0, active: 0, peak: 0, gate: () => true };
  // 页面真正发出分片的次数。代理层的 puts 会晚一点才记到暂停前已发出的请求。
  await p.addInitScript(() => { window.sentChunks = 0; const { open, send } = XMLHttpRequest.prototype;
    XMLHttpRequest.prototype.open = function (method, ...rest) { this.isPut = method === 'PUT'; return open.call(this, method, ...rest); };
    XMLHttpRequest.prototype.send = function (body) { if (this.isPut) window.sentChunks++; return send.call(this, body); }; });
  await p.route('**/v0/file/chunked/**', async route => {
    const q = route.request(), method = q.method();
    if (method === 'POST' && q.url().endsWith('/chunked/')) net.created++;
    if (method === 'DELETE') net.deleted++;
    if (method !== 'PUT') return route.continue();
    const n = +q.url().split('/').pop(); net.puts.push(n); net.peak = Math.max(net.peak, ++net.active);
    try {
      if (await net.gate(n) === 'cut') return await route.abort('connectionreset');
      const r = await route.fetch(); if (r.status() < 300) net.done.push(n); await route.fulfill({ response: r });
    } catch { /* 页面已中止该请求 */ } finally { net.active--; }
  });
  const open = async t => { await p.locator('#sidepanel [data-testid=contact]').filter({ has: p.locator('.contact-title', { hasText: t }) }).click(); await p.locator('#topic-title').filter({ hasText: t }).waitFor(); };
  const attach = async f => { await p.locator('input[type=file]:not([accept]):not([data-testid])').last().setInputFiles(f.path); await p.locator('#image-preview .doc-card').waitFor(); await p.locator('#image-preview [aria-label="发送消息"]').first().click(); };
  const card = p.locator('[data-testid=transfer]'), state = s => p.locator(`[data-testid=transfer][data-state=${s}]`).waitFor({ timeout: 20000 });
  const received = async (f, t = topic, who = peer) => { await until(() => files(who, t).length, 20000, '附件消息'); await sleep(700);
    const list = files(who, t), d = list[0], got = await download(who, ref(d).ref); return { one: list.length === 1, msg: d, same: got.code === 200 && sha(got.data) === sha(f.data), name: ref(d).name === f.name && ref(d).size === f.data.length }; };
  try { await p.goto(base); await signIn(p, me); await open('资料群'); await run({ p, net, me, peer, other, topic, open, attach, card, state, received }); } catch (e) { ok(false, name + '：' + e.message.split('\n').slice(0, 3).join(' ')); if (shots) await p.screenshot({ path: join(shots, 'fail-' + name + '.png') }).catch(() => {}); }
  await ctx.close();
}
const MB = 1 << 20;
await Promise.all([
  scene('断线与暂停', async ({ p, net, attach, card, state, received }) => {
    const f = make('方案.zip', 22 * MB + 5); let cuts = 0;
    net.gate = async n => { if (n >= 2 && cuts < 3) { cuts++; return 'cut'; } if (n >= 4) await until(() => net.open, 30000, '放行'); return true; };
    await attach(f); await until(() => net.done.length >= 4, 30000, '前四片'); await state('uploading');
    ok(/正在上传 \d+%/.test(await card.innerText()), '显示中文状态和百分比'); if (shots) await p.screenshot({ path: join(shots, 'upload-progress.png') });
    // 在点击的同一刻读数，之后一次都不能多。
    const sent = () => p.evaluate(() => window.sentChunks);
    const [n, routed] = [await p.evaluate(() => { document.querySelector('[data-testid=transfer-pause]').click(); return window.sentChunks; }), net.puts.length];
    await state('paused'); net.open = true; await sleep(800); const after = await sent();
    ok(n >= 4 && after === n && net.puts.length <= after, `暂停后不再发送新分片 发出 ${n} → ${after}，代理层 ${routed} → ${net.puts.length}`);
    await p.click('[data-testid=transfer-resume]'); const r = await received(f);
    ok(r.same && r.name, '断线、暂停后继续，收到的文件内容、名称和大小一致'); ok(r.one, '只发出一条附件消息'); ok(net.peak <= 3, '同时上传不超过 3 片 实测 ' + net.peak); ok(await card.count() === 0, '完成后上传卡片消失'); }),
  scene('刷新后续传', async ({ p, net, topic, me, open, attach, card, state, received }) => {
    const f = make('录像.bin', 18 * MB), wrong = make('录像.bin', 18 * MB);
    net.gate = n => n < 2 ? true : new Promise(() => {});
    await attach(f); await until(() => net.done.length === 2, 30000, '两片'); await p.reload(); await p.locator('#topic-title').filter({ hasText: '资料群' }).waitFor(); await state('select');
    ok((await card.innerText()).includes('请重新选择同一文件'), '刷新后提示重新选择同一文件'); if (shots) await p.screenshot({ path: join(shots, 'upload-reselect.png') });
    net.gate = () => true; const before = net.puts.length;
    await p.setInputFiles('[data-testid=transfer-file]', wrong.path); await p.getByText('选择的不是同一个文件').waitFor(); ok(net.puts.length === before, '大小相同但内容不同的文件被拒绝，没有上传任何分片');
    await p.setInputFiles('[data-testid=transfer-file]', f.path); const r = await received(f); const again = net.puts.slice(before);
    ok(!again.includes(0) && !again.includes(1) && again.length === 3, '只补传缺少的分片 ' + again); ok(r.same && r.one, '内容一致，只有一条消息'); ok(net.created === 1, '沿用原来的上传会话'); }),
  scene('切换会话与账号', async ({ p, net, me, peer, other, topic, open, attach, card, received }) => {
    const f = make('报表.dat', 9 * MB); net.gate = () => until(() => net.open, 30000, '放行').then(() => true);
    await attach(f); await until(() => net.puts.length, 20000, '开始上传'); await open('丙'); ok(await card.count() === 0, '别的会话中看不到这个上传'); net.open = true;
    const r = await received(f); ok(r.same && r.one, '切换会话后仍发回原会话'); ok(files(other, me.uid).length === 0, '没有误发到当前会话');
    net.open = false; await open('资料群'); await attach(make('机密.dat', 9 * MB)); await until(() => net.puts.length > 3, 20000, '第二个上传');
    await p.locator('#side-caption-panel a', { hasText: 'settings' }).click(); for (const icon of ['security', 'exit_to_app']) await p.locator('#sidepanel a.flat-button', { hasText: icon }).click();
    await p.locator('#inputLogin').waitFor(); ok(!await p.evaluate(() => JSON.stringify(sessionStorage).includes('机密')), '退出后本地没有留下文件名'); net.open = true;
    await signIn(p, peer); await open('资料群'); await sleep(800); ok(await card.count() === 0, '下一个账号看不到上一账号的上传'); ok(files(peer, topic).length === 1, '退出后未完成的文件没有发出'); }),
  scene('取消', async ({ p, net, peer, topic, attach, card, state }) => {
    net.gate = n => n < 1 ? true : new Promise(() => {}); await attach(make('草稿.dat', 9 * MB)); await until(() => net.done.length, 20000, '第一片');
    await p.click('[data-testid=transfer-cancel]'); await sleep(1000);
    ok(await card.count() === 0 && net.deleted === 1 && files(peer, topic).length === 0, '取消后卡片消失，通知服务器清理，没有发出消息'); }),
  scene('上传中被移出群', async ({ p, net, me, peer, topic }) => {
    const f = make('外泄.dat', 9 * MB); const member = await browser.newContext({ locale: 'zh-CN' }), q = await member.newPage(); q.setDefaultTimeout(10000); let puts = 0, go;
    const hold = new Promise(r => { go = r; }); await q.route('**/v0/file/chunked/**', async route => { if (route.request().method() === 'PUT') { puts++; await hold; } await route.continue().catch(() => {}); });
    await q.goto(base); await signIn(q, peer); await q.locator('#sidepanel [data-testid=contact]').filter({ hasText: '资料群' }).click(); await q.locator('#topic-title').filter({ hasText: '资料群' }).waitFor();
    await q.locator('input[type=file]:not([accept])').last().setInputFiles(f.path); await q.locator('#image-preview .doc-card').waitFor(); await q.locator('#image-preview [aria-label="发送消息"]').first().click();
    await until(() => puts, 20000, '开始上传'); await me.req('del', { topic, what: 'sub', user: peer.uid }); await sleep(300); go(); await sleep(3000);
    ok(files(me, topic).length === 0, '被移出群后文件没有发到群里'); ok(await q.locator('[data-testid=transfer]').count() === 0, '被移出群后上传卡片一并清除'); await member.close(); }),
]);
for (const c of users) await c.req('del', { what: 'user', hard: true }).catch(() => {});
rmSync(dir, { recursive: true }); await browser.close(); process.exit(bad ? 1 : 0);
