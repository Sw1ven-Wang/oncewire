// Run from the repository root against a disposable Tinode lab deployment.
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {mkdir} from 'node:fs/promises';
import {chromium} from 'playwright';
import {Client} from './lib/tn.mjs';

const base = process.env.BASE || 'http://127.0.0.1:6060';
const web = process.env.WEBAPP || base;
const project = process.env.PROJECT || 'tinode-lab-mod';
const evidence = process.env.EVIDENCE_DIR || 'reports/evidence/m3';
await mkdir(evidence, {recursive: true});
const browser = await chromium.launch();
const stamp = randomUUID().slice(0, 8);
const title = '研发小组';
const errors = [];
const regressions = [];
function check(ok, reason) {
  log((ok ? 'PASS ' : 'FAIL ') + reason);
  if (!ok) regressions.push(reason);
}
async function paint(page) {
  await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done()))));
}
async function choose(page, name, data = Buffer.alloc(512 * 1024), type = 'text/plain') {
  const chooser = page.waitForEvent('filechooser');
  await press(page.getByLabel(type === 'image/png' ? '添加图片' : '发送文件'));
  await (await chooser).setFiles({name, mimeType: type, buffer: data});
  await page.locator('#image-preview').waitFor();
}

async function backgroundFailure(page, mobile) {
  const quoteSeq = mobile ? null : await row(page, '午休前').getAttribute('data-seq');
  const name = mobile ? '手机文档.txt' : '桌面文档.txt';
  const draft = '未完成的说明' + name;
  if (mobile) await page.setViewportSize({width: 390, height: 844});
  if (!mobile) {
    await press(row(page, '午休前').getByLabel('消息菜单'));
    await press(page.getByText('回复', {exact: true}));
    await page.locator('#reply-quote-preview').waitFor();
  }
  await page.fill('#send-message-input', draft);
  const request = new Promise(resolve => page.route('**/v0/file/u/**', route => resolve(route), {times: 1}));
  await choose(page, name);
  await press(page.locator('#image-preview [aria-label=发送消息]'));
  const route = await request;
  if (mobile) await press(page.locator('#hide-message-view'));
  else await open(page, accounts[1].name);
  await route.abort();
  await paint(page);
  check((await chat(page, title).innerText()).includes('附件未上传'), 'B1 会话列表提示 ' + name);
  assert.equal(await page.getByTestId('upload-retry').count(), 0);
  await open(page, title);
  check((await page.inputValue('#send-message-input')) === draft, 'G4 切换后保留草稿 ' + name);
  const retry = page.getByTestId('upload-retry');
  check(await retry.isVisible(), 'B1 返回会话后可重试 ' + name);
  if (await retry.isVisible()) {
    if (mobile) {
      await press(page.getByTestId('upload-cancel'));
      assert.equal(await retry.count(), 0);
    } else {
      await press(retry);
      await row(accounts[1].page, name).waitFor();
      assert.equal(await row(page, name).count(), 1);
      check(accounts[0].fileHead?.reply === quoteSeq &&
        !accounts[0].fileHead?.replace, 'G2 重试保留原回复');
    }
  }
  await page.fill('#send-message-input', '');
  if (mobile) await page.setViewportSize({width: 1240, height: 780});
}

async function conversionAndScroll(page, owner, group) {
  // Pause native image conversion after Send, then change the selected chat.
  const png = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=', 'base64');
  await choose(page, '原会话.png', png, 'image/png');
  await page.fill('#image-preview textarea', '图片应发回原会话');
  await page.evaluate(() => {
    const read = FileReader.prototype.readAsDataURL;
    FileReader.prototype.readAsDataURL = function(blob) {
      FileReader.prototype.readAsDataURL = read;
      window.finishImage = () => read.call(this, blob);
    };
  });
  await press(page.locator('#image-preview [aria-label=发送消息]'));
  await page.waitForFunction(() => !!window.finishImage);
  await open(page, accounts[1].name);
  await page.evaluate(() => window.finishImage());
  await page.waitForFunction(() => window.imagePublished);
  check(owner.imageTopic === group, 'G7 图片转码后仍提交至原会话');
  await open(page, title);
  await row(page, '验收记录 109').waitFor();
  await paint(page);
  const panel = page.getByTestId('msg-list');
  await panel.evaluate(el => { el.scrollTop = el.scrollHeight / 2; });
  await paint(page);
  check(!await page.getByTestId('jump-latest').evaluate(el => el.classList.contains('hidden')), 'G6 换会话后首次滚动即显示回到底部');
  const top = await panel.evaluate(el => el.scrollTop);
  await choose(page, '预览.txt');
  await press(page.locator('#image-preview [aria-label=关闭]'));
  await panel.waitFor();
  await paint(page);
  check(Math.abs(await panel.evaluate(el => el.scrollTop) - top) <= 2, 'I1 关闭预览恢复阅读位置');
}

const pending = '我来整理演示文档，下午三点前发给大家。';
const accounts = ['林晓', '周远', '陈宁'].map((name, i) => ({
  name, login: 'qa' + stamp + i, password: randomUUID().slice(0, 16)
}));
const started = Date.now();
const log = text => console.log(project, Math.round((Date.now() - started) / 100) / 10, text);
const shot = (p, name) => p.screenshot({path: evidence + '/' + name + '.png', animations: 'disabled'});
const row = (p, text) => p.getByTestId('msg').filter({hasText: text});
// Previews may contain the same text, e.g. a shared card.
const chat = (p, name) => p.locator('#sidepanel [data-testid=contact]').filter({has: p.locator('.contact-title', {hasText: name})});
async function press(target, key = 'Enter') {
  await target.waitFor({state: 'visible'});
  await target.press(key);
}
async function send(p, text) {
  const box = p.locator('#send-message-input');
  await box.fill(text);
  await box.press('Enter');
  await row(p, text).waitFor();
}
async function login(p, account) {
  await p.fill('#inputLogin', account.login);
  await p.keyboard.press('Tab');
  assert.ok(await p.locator('input[type=password]').evaluate(el =>
    el.matches(':focus-visible') && getComputedStyle(el).outlineStyle !== 'none'));
  await p.locator('input[type=password]').fill(account.password);
  const keep = p.locator('#save-token');
  if (await keep.getAttribute('aria-checked') === 'false') await press(keep, 'Space');
  await press(p.locator('button[type=submit]'));
  if (account.releaseLogin) {
    await p.locator('.load-spinner-box').getByText(/正在加载/).waitFor();
    account.releaseLogin();
    account.releaseLogin = null;
  }
  await p.getByLabel('新建会话').waitFor();
}
async function setup(account) {
  const client = account.client = new Client(base);
  await client.connect();
  const secret = Buffer.from(account.login + ':' + account.password).toString('base64');
  const result = await client.req('acc', {user: 'new', scheme: 'basic', secret, desc: {public: {fn: account.name}}});
  assert.ok(result.code < 300, JSON.stringify(result));
  await client.login(account.login, account.password);
  const p = account.page = await browser.newPage({viewport: {width: 1240, height: 780}, locale: 'en-US'});
  p.setDefaultTimeout(6500);
  p.on('pageerror', e => errors.push(e.message));
  await p.addInitScript(url => {
    const addr = new URL(url);
    localStorage.setItem('settings', JSON.stringify({
      serverAddress: addr.host, secureConnection: addr.protocol === 'https:', transport: 'ws'
    }));
  }, base);
  const sent = new Map();
  // Hold a real login packet until the loading indicator has painted.
  const gate = new Promise(resolve => { account.releaseLogin = resolve; });
  await p.routeWebSocket('**/v0/channels*', socket => {
    if (account.offline) return socket.close();
    const server = socket.connectToServer();
    account.cut = () => { socket.close(); server.close(); };
    socket.onMessage(raw => {
      const {pub, sub, login} = JSON.parse(raw);
      if (JSON.stringify(pub?.content || '').includes('图片应发回原会话')) {
        account.imageTopic = pub.topic;
        p.evaluate(() => { window.imagePublished = true; });
      }
      const {set} = JSON.parse(raw);
      if (pub) account.lastPub = pub;
      if (set?.sub?.user && account.rejectInvite) {
        return socket.send(JSON.stringify({ctrl: {id: set.id, code: 403, text: 'permission denied'}}));
      }
      if (JSON.stringify(pub?.content || '').includes('桌面文档.txt')) account.fileHead = pub.head;
      if (sub?.topic === account.failFirst && account.failFirst) {
        account.failFirst = null;
        return socket.send(JSON.stringify({ctrl: {id: sub.id, code: 500, text: 'internal error'}}));
      }
      if (login?.scheme === 'token' && account.rejectToken) {
        account.rejections++;
        return socket.send(JSON.stringify({ctrl: {id: login.id, code: account.rejectToken, text: 'invalid token'}}));
      }
      if (/^(new|nch)/.test(sub?.topic)) {
        account.created = (account.created || 0) + 1;
        account.createId = sub.id;
      }
      if (sub?.topic?.startsWith('usr')) (account.peerSubs ||= []).push(sub);
      if (login) return gate.then(() => server.send(raw));
      if (pub?.content === pending) sent.set(pub.id, pub.head['x-im-cmid']);
      if (sub?.topic === 'me' && account.cutLogin) {
        account.cutLogin = false;
        return account.cut();
      }
      server.send(raw);
    });
    server.onMessage(raw => {
      const {ctrl, data, pres} = JSON.parse(raw);
      if (pres?.topic === 'me' && pres.what === 'msg') account.notified?.();
      if (ctrl && sent.has(ctrl.id)) {
        if (ctrl.params?.dup) account.duplicate = true;
        if (account.drop) {
          account.lost = sent.get(ctrl.id);
          return;
        }
      }
      if (account.drop && data?.content === pending) return;
      if (ctrl && ctrl.id === account.createId && account.holdCreate) {
        return account.holdCreate.then(() => socket.send(raw));
      }
      socket.send(raw);
    });
  });
  if (new URL(web).origin !== new URL(base).origin) {
    // Serve the candidate static build at the lab origin, like the deployed
    // reverse proxy. File requests and sockets still go directly to Tinode.
    await p.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== new URL(base).origin || url.pathname.startsWith('/v0/')) {
        return route.continue();
      }
      const asset = new URL(web);
      asset.pathname = url.pathname;
      asset.search = url.search;
      const response = await p.request.get(asset.href);
      await route.fulfill({response});
    });
  }
  await p.goto(base);
  await login(p, account);
  return p;
}
async function open(p, name) {
  await press(chat(p, name));
  await p.locator('#topic-title').filter({hasText: name}).waitFor();
  await p.locator('#send-message-input, .accept-invite-panel button.primary').first().waitFor();
  const accept = p.getByRole('button', {name: '接受'});
  if (await accept.isVisible()) await press(accept);
  await p.locator('#send-message-input').waitFor();
}
async function info(p) {
  await press(p.getByLabel('会话菜单'));
  await press(p.locator('ul.menu li').first());
  await p.locator('#info-view').waitFor();
}
async function members(p) {
  await info(p);
  await press(p.locator('#info-view a').filter({hasText: 'person_add'}));
  await p.locator('#group-manager').waitFor();
}
const closeInfo = p => press(p.locator('#info-view a[aria-label=关闭]').first());
async function narrow(p) {
  assert.ok(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth &&
    [...document.querySelectorAll('#sidepanel,#topic-view,#send-message-input')].every(el => {
      const rect = el.getBoundingClientRect();
      return rect.left >= 0 && rect.right <= innerWidth && rect.bottom <= innerHeight;
    })));
}
try {
  const [alice, bob, carol] = accounts;
  carol.cutLogin = true;
  const [a, b, c] = await Promise.all(accounts.map(setup));
  await c.locator('.info-box.warning').waitFor();
  assert.ok(await c.evaluate(() => !!JSON.parse(localStorage.getItem('auth-token'))?.token));
  await c.reload();
  await c.getByLabel('新建会话').waitFor();
  await a.getByText(/暂无会话/).waitFor();
  log('登录、空列表、首次订阅断线与刷新恢复');
  await c.evaluate(uid => {location.hash = '#/' + uid;}, bob.client.uid);
  await c.locator('#send-message-input').waitFor();
  await paint(c);
  check(!carol.peerSubs?.some(s => s.topic === bob.client.uid), 'N3 直接网址只预览');
  await c.evaluate(() => {location.hash = '';});
  for (const friend of [bob, carol]) {
    await press(a.getByLabel('新建会话'));
    await a.fill('input.search', friend.login);
    await a.keyboard.press('Enter');
    await press(chat(a, friend.name));
    await a.locator('#send-message-input').waitFor();
    await paint(a);
    check(!alice.peerSubs?.some(sub => sub.topic === friend.client.uid) &&
      !await chat(friend.page, alice.name).count(), 'I2 只查看联系人不会创建对方会话');
    if (friend === bob) {
      await a.reload();
      await a.locator('#send-message-input').waitFor();
      check(!alice.peerSubs?.some(sub => sub.topic === friend.client.uid), 'I2 刷新联系人预览不建会话');
      alice.failFirst = friend.client.uid;
    }
    await send(a, friend.name + '，稍后一起核对发布计划。');
    if (friend === bob) {
      await a.getByTestId('msg-retry').waitFor();
      assert.equal(alice.failFirst, null);
      await press(a.getByTestId('msg-retry'));
    }
    alice.failFirst = null;
    await open(friend.page, alice.name);
    await row(friend.page, '稍后一起核对').waitFor();
    assert.equal(await row(friend.page, '稍后一起核对').count(), 1);
  }
  alice.offline = true;
  alice.cut();
  await a.locator('.info-box.warning').waitFor();
  alice.offline = false;
  await press(a.getByText('立即重连'));
  await a.locator('.info-box.warning').waitFor({state: 'hidden'});
  await a.waitForFunction(() => document.querySelector('[data-sync-state=idle]'));
  await a.waitForTimeout(350);
  const joins = alice.peerSubs.filter(s => s.topic === carol.client.uid);
  check(joins.length >= 2 && !joins.at(-1).set?.sub?.mode, 'I3 私聊重连不改权限');
  log('账号搜索和私聊');
  await press(a.getByLabel('新建会话'));
  await press(a.locator('a[data-id=grp]'));
  await a.fill('#new-topic-fn', title);
  // The contact list is refreshed while the group still has a temporary name.
  let created;
  alice.holdCreate = new Promise(resolve => { created = resolve; });
  await a.keyboard.press('Enter');
  await a.waitForURL(/#\/new/);
  const notified = new Promise(resolve => { alice.notified = resolve; });
  assert.ok((await bob.client.sub(alice.client.uid)).code < 400);
  await bob.client.pub(alice.client.uid, '建群时收到的消息');
  await notified;
  await a.waitForTimeout(300);
  created();
  await a.waitForURL(/#\/grp/);
  const group = a.url().split('#/')[1].split('?')[0];
  await open(a, bob.name);
  await open(a, title);
  assert.ok(a.url().includes(group));
  const temporary = await a.evaluate(() => {
    location.hash = '#/new12345';
    return new Promise(done => setTimeout(() => done(document.querySelector('#send-message-input')), 300));
  });
  check(alice.created === 1 && !temporary, '建群只创建一个群，临时名称不能再次建群');
  await open(a, title);
  await info(a);
  await press(a.locator('#info-view a').filter({hasText: 'security'}));
  await a.locator('#info-view .quoted tt').first().waitFor();
  check(await a.locator('#info-view .quoted tt[role=button][tabindex="0"]').count() === 2, 'G5 群权限键盘操作');
  await closeInfo(a);
  await members(a);
  alice.rejectInvite = true;
  for (const friend of [bob, carol]) {
    await press(a.locator('#group-manager li').filter({hasText: friend.name}));
  }
  await press(a.locator('#group-manager button.primary'));
  await a.locator('.info-box.error').first().waitFor();
  const error = await a.locator('.info-box.error').first().innerText();
  check(error.includes(bob.name) && error.includes(carol.name), 'G1 所有失败成员名字可见');
  alice.rejectInvite = false;
  await closeInfo(a);
  await members(a);
  for (const friend of [bob, carol]) {
    await a.fill('#group-manager input', friend.name);
    await press(a.locator('#group-manager li').filter({hasText: friend.name}));
  }
  await press(a.locator('#group-manager button.primary'));
  await a.locator('#topic-last-seen').getByText('3 位成员').waitFor();
  await a.locator('.info-box.error').waitFor({state: 'hidden'});
  await closeInfo(a);
  await Promise.all([open(b, title), open(c, title)]);
  await send(a, '早上好！今天一起过一遍发布清单。');
  await send(b, '接口联调已完成，测试环境可以使用了。');
  await send(c, '我会在午休前完成回归测试。');
  await row(a, '午休前').waitFor();
  assert.ok(!(await a.locator('#topic-view').innerText()).includes('未找到'));
  await a.getByText('今天', {exact: true}).waitFor();
  await shot(a, 'group');
  log('建群、邀请、三人群聊和日期');
  await open(a, bob.name);
  const secret = '不要转发这份私密草稿';
  await a.fill('#send-message-input', secret);
  await open(a, title);
  await press(row(a, '午休前').getByLabel('消息菜单'));
  await press(a.getByText('重定向', {exact: true}));
  await press(a.locator('.forward-dialog [data-testid=contact]').filter({hasText: bob.name}));
  await a.locator('#reply-quote-preview').waitFor();
  alice.lastPub = null;
  await press(a.locator('#topic-view [aria-label=发送消息]'));
  await a.locator('#send-message-input').waitFor();
  await paint(a);
  await open(b, alice.name);
  await row(b, '午休前').waitFor();
  assert.equal(await row(b, secret).count(), 0);
  await open(b, title);
  check(alice.lastPub?.head?.forwarded && !alice.lastPub.head.reply &&
    alice.lastPub.content.txt.includes('午休前') && !JSON.stringify(alice.lastPub).includes(secret) &&
    await a.inputValue('#send-message-input') === secret, 'N1 转发不夹带或清除目标草稿');
  for (const action of ['回复', '编辑']) {
    await open(a, title);
    await press(row(a, action === '回复' ? '午休前' : '早上好').getByLabel('消息菜单'));
    await press(a.getByText(action, {exact: true}));
    await a.locator('#reply-quote-preview').waitFor();
    await info(a);
    await press(a.locator('#info-view a').filter({hasText: 'share'}));
    await press(a.locator('.forward-dialog [data-testid=contact]').filter({hasText: bob.name}));
    await a.locator('#image-preview').waitFor();
    alice.lastPub = null;
    await press(a.locator('#image-preview [aria-label=发送消息]'));
    await a.locator('#send-message-input').waitFor();
    for (let i = 0; !alice.lastPub && i < 100; i++) await a.waitForTimeout(20);
    const card = alice.lastPub;
    await send(a, action + '之后的新消息');
    for (let i = 0; alice.lastPub === card && i < 100; i++) await a.waitForTimeout(20);
    const next = alice.lastPub;
    check(card.topic === next.topic && !card.head.reply && !card.head.replace &&
      !/午休前|早上好/.test(JSON.stringify(card)) && next !== card && !next.head.replace && !next.head.reply,
      'P1 ' + action + '中分享名片不带走原会话内容');
  }
  await a.fill('#send-message-input', secret);
  await press(row(a, '稍后一起核对').getByLabel('消息菜单'));
  await press(a.getByText('编辑', {exact: true}));
  await a.locator('#reply-quote-preview').waitFor();
  await a.fill('#send-message-input', '修改中的文字');
  await choose(a, '编辑预览.txt');
  await press(a.locator('#preview-caption-panel [aria-label=关闭]'));
  check(await a.inputValue('#send-message-input') === '修改中的文字', 'N5 预览保留编辑文本');
  await press(a.locator('#reply-quote-preview .cancel a'));
  check(await a.inputValue('#send-message-input') === secret, 'N4 取消编辑恢复独立草稿');
  await a.fill('#send-message-input', '已完成可发送的内容');
  await open(a, title);
  await open(a, bob.name);
  await a.locator('#send-message-input').press('Enter');
  await row(a, '已完成可发送的内容').waitFor();
  await press(row(a, '稍后一起核对').getByLabel('消息菜单'));
  await press(a.getByText('编辑', {exact: true}));
  await a.locator('#reply-quote-preview').waitFor();
  await open(a, title);
  await open(a, bob.name);
  check(await a.inputValue('#send-message-input') === '', 'N4 已入箱草稿在切换编辑后不再出现');
  await open(a, title);
  bob.offline = true;
  bob.cut();
  await b.locator('.info-box.warning').waitFor();
  await send(a, '上线前请再检查一次回滚步骤。');
  await send(c, '已核对，回滚脚本可以正常执行。');
  bob.offline = false;
  await press(b.getByText('立即重连'));
  await row(b, '回滚脚本').waitFor();
  await row(b, '上线前').waitFor();
  await send(a, '收到，谢谢！');
  await row(b, '收到，谢谢').waitFor();
  await shot(b, 'reconnected');
  log('断线与重连补齐');
  const draft = '文件里有详细的测试步骤。';
  const filename = '发布清单.txt';
  await a.fill('#send-message-input', draft);
  await a.route('**/v0/file/u/**', route => route.abort(), {times: 1});
  const chooser = a.waitForEvent('filechooser');
  await press(a.getByLabel('发送文件'));
  await (await chooser).setFiles({name: filename, mimeType: 'text/plain', buffer: Buffer.alloc(512 * 1024, 65)});
  await press(a.locator('#image-preview [aria-label=发送消息]'));
  await a.getByText(/上传失败/).waitFor();
  assert.equal(await a.inputValue('#send-message-input'), draft);
  await press(a.getByTestId('upload-retry'));
  await row(b, filename).waitFor();
  assert.equal(await a.inputValue('#send-message-input'), draft);
  await a.locator('#send-message-input').press('Enter');
  await row(b, draft).waitFor();
  log('文件上传失败、重试和保留输入');
  await b.setViewportSize({width: 390, height: 844});
  await press(b.locator('#hide-message-view'));
  await chat(b, title).waitFor();
  await narrow(b);
  await shot(b, 'mobile-list');
  await open(b, title);
  await row(b, filename).waitFor();
  await narrow(b);
  await shot(b, 'mobile-chat');
  await b.setViewportSize({width: 390, height: 440});
  await narrow(b);
  assert.ok(await b.locator('#send-message-input').evaluate(el => {
    const r = el.getBoundingClientRect();
    return document.elementFromPoint(r.x + 5, r.y + 5) === el;
  }));
  await send(b, '在手机上也能看到附件。');
  await row(a, '在手机上').waitFor();
  await b.setViewportSize({width: 1240, height: 780});
  log('390×844 列表、返回、聊天、发送');
  alice.drop = true;
  await send(a, pending);
  await row(a, pending).locator('[data-status=unconfirmed]').waitFor({timeout: 12000});
  assert.ok(alice.lost);
  await shot(a, 'unconfirmed');
  alice.drop = false;
  await press(row(a, pending).getByTestId('msg-retry'));
  await row(a, pending).locator('[data-status=accepted],[data-status=received],[data-status=read]').waitFor();
  assert.ok(alice.duplicate);
  assert.equal(await row(a, pending).getAttribute('data-cmid'), alice.lost);
  for (const p of [a, b, c]) assert.equal(await row(p, pending).count(), 1);
  log('待确认和重复确认合并');
  await backgroundFailure(a, false);
  await backgroundFailure(a, true);
  await members(a);
  await press(a.getByLabel('移除 陈宁'));
  await press(a.locator('#group-manager button.primary'));
  await c.getByTestId('topic-revoked').waitFor();
  await c.getByTestId('topic-rejoin').waitFor();
  await closeInfo(a);
  await a.locator('#topic-last-seen').getByText('2 位成员').waitFor();
  await info(b);
  await press(b.locator('#info-view a').filter({hasText: 'security'}));
  await press(b.locator('#info-view a').filter({hasText: 'exit_to_app'}));
  await press(b.locator('.alert button.primary'));
  await chat(b, title).waitFor({state: 'detached'});
  log('移除、无权限、退出群聊');
  assert.equal((await alice.client.sub(group)).code, 200);
  for (let i = 0; i < 110; i++) {
    const r = await alice.client.pub(group, '验收记录 ' + i);
    assert.equal(r.code, 202);
  }
  await row(a, '验收记录 109').waitFor();
  await a.reload();
  await row(a, '验收记录 109').waitFor();
  assert.equal(await row(a, '早上好').count(), 0);
  await press(a.getByTestId('msg-list'), 'Home');
  await row(a, '早上好').waitFor();
  assert.equal(await row(a, pending).count(), 1);
  await conversionAndScroll(a, alice, group);
  await a.route('**/v0/file/u/**', route => route.abort(), {times: 1});
  await choose(a, '刷新前.txt');
  await press(a.locator('#image-preview [aria-label=发送消息]'));
  await a.getByTestId('upload-retry').waitFor();
  await a.reload();
  await a.getByText(/刷新后无法恢复文件/).waitFor();
  assert.equal(await a.getByTestId('upload-retry').count(), 0);
  await press(a.getByTestId('upload-cancel'));
  assert.equal(await a.getByTestId('upload-cancel').count(), 0);
  await a.fill('#send-message-input', '登出时丢弃草稿');
  log('B1 刷新后只提供重新选择提示');
  await press(a.getByLabel('设置', {exact: true}));
  await press(a.locator('#sidepanel a.flat-button').filter({hasText: 'security'}));
  await press(a.locator('#sidepanel a.flat-button').filter({hasText: 'exit_to_app'}));
  await a.locator('#inputLogin').waitFor();
  assert.equal(await a.evaluate(() => localStorage.getItem('auth-token')), null);
  await login(a, alice);
  await chat(a, title).waitFor();
  await open(a, title);
  assert.equal(await a.inputValue('#send-message-input'), '');
  log('历史分页、刷新恢复、退出再登录');
  for (const [account, code] of [[bob, 400], [carol, 404]]) {
    account.rejections = 0;
    account.rejectToken = code;
    await account.page.reload();
    await account.page.waitForFunction(() => !localStorage.getItem('auth-token'));
    assert.equal(account.rejections, 1);
    await account.page.locator('#inputLogin').waitFor();
    await account.page.reload();
    await account.page.locator('#inputLogin').waitFor();
    assert.equal(account.rejections, 1);
    await paint(account.page);
    check(await account.page.evaluate(() => !localStorage.getItem('auth-token')), 'I4 无效令牌 ' + code);
  }
  assert.deepEqual(regressions, []);
  assert.deepEqual(errors, []);
  log('PASS');
} catch (e) {
  for (const account of accounts) {
    if (account.page) console.error(account.name, account.page.url(), (await account.page.locator('body').innerText()).slice(-350));
  }
  console.error(errors);
  throw e;
} finally {
  await browser.close();
  for (const {client} of accounts) {
    if (client?.uid) await client.req('del', {what: 'user', hard: true}).catch(() => {});
    client?.close();
  }
}
