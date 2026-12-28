// 界面语言：切换、记住选择、保留草稿与连接、断网可用、英文界面无中文残留
// 运行：BASE=http://127.0.0.1:6560 node tests/language.mjs（需要演示账号）
import { mkdirSync } from 'node:fs';
import assert from 'node:assert/strict';
import { chromium } from 'playwright';

const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const EVIDENCE_DIR = process.env.EVIDENCE_DIR || '.run/language';
mkdirSync(EVIDENCE_DIR, { recursive: true });

const browser = await chromium.launch({ headless: true });
let failed = 0;
const cases = [];
const run = (name, fn) => cases.push([name, fn]);
async function runCase([name, fn]) {
  const context = await browser.newContext({ viewport: { width: 1500, height: 900 }, locale: 'en-US' });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  page.sockets = 0;
  page.on('websocket', () => page.sockets++);
  try {
    await fn(page, context);
    console.log(`[PASS] ${name}`);
  } catch (err) {
    failed++;
    await page.screenshot({ path: `${EVIDENCE_DIR}/fail-${failed}.png` });
    console.log(`[FAIL ${failed}] ${name}: ${err.message}`);
  } finally {
    await context.close();
  }
}

const pick = (page, code) => page.click(`input[name="language-select"][value="${code}"]`);
const lang = page => page.getAttribute('html', 'lang');
const shot = (page, name) => page.screenshot({ path: `${EVIDENCE_DIR}/${name}.png` });
const icon = (page, scope, name) => page.locator(`${scope} a`, { hasText: name }).first().click();

async function open(page, hash = '') {
  await page.goto('about:blank');
  await page.goto(BASE + hash, { waitUntil: 'networkidle' });
  await page.waitForSelector('#inputLogin, #self-avatar');
}

async function login(page) {
  await page.fill('#inputLogin', 'alice');
  await page.fill('input[type="password"]', 'alice123');
  if ((await page.innerText('#save-token')).trim() == 'check_box_outline_blank') await page.click('#save-token');
  await page.click('button[type="submit"]');
  await page.waitForSelector('#self-avatar');
  await page.waitForSelector('#sidepanel .contact-box li');
}

// 收集可见文字和无障碍标签中的中文。语言名称本身、会话名、消息正文、用户资料除外。
const leftovers = page => page.evaluate(() => {
  const skip = '.language-select, .lettertile, .message-content, #topic-title, .contact-box .text-box > div:first-child, .contact-comment, .large.ellipsized';
  const found = [], chinese = /[\u4e00-\u9fff]/;
  for (const el of document.querySelectorAll('body *')) {
    if (el.closest(skip) || !el.checkVisibility()) continue;
    for (const node of el.childNodes) {
      if (node.nodeType == Node.TEXT_NODE && chinese.test(node.data)) found.push(node.data);
    }
    for (const name of ['aria-label', 'title', 'placeholder']) {
      if (chinese.test(el.getAttribute(name))) found.push(`${name}=${el.getAttribute(name)}`);
    }
  }
  return found;
});

run('登录页：默认中文，切到英文立即生效并保留已填内容，刷新后仍是英文', async page => {
  await open(page);
  assert.equal(await lang(page), 'zh');
  assert.equal(await page.getAttribute('input[type="password"]', 'placeholder'), '密码');
  assert.match(await page.innerText('#login-form'), /改造版/);
  await shot(page, 'login-zh');
  await page.fill('#inputLogin', 'someone');
  await pick(page, 'en');
  await page.waitForSelector('html[lang="en"]');
  assert.equal(await page.inputValue('#inputLogin'), 'someone');
  assert.equal(await page.getAttribute('input[type="password"]', 'placeholder'), 'Password');
  assert.deepEqual(await leftovers(page), []);
  await shot(page, 'login-en');
  await page.reload({ waitUntil: 'networkidle' });
  await page.waitForSelector('#inputLogin');
  assert.equal(await lang(page), 'en');
  assert.deepEqual(await leftovers(page), []);
  for (const name of ['person_add', 'settings']) {
    await icon(page, '#side-caption-panel', name);
    await page.waitForTimeout(300);
    assert.deepEqual(await leftovers(page), []);
    await icon(page, '#side-caption-panel', /close|arrow_back/);
  }
  await page.click('a[href="#reset"]');
  await page.waitForTimeout(300);
  assert.deepEqual(await leftovers(page), []);
});

run('网址里的 hl 只影响本次打开，不改变已保存的选择', async page => {
  await open(page);
  await pick(page, 'en');
  await page.waitForSelector('html[lang="en"]');
  await open(page, '/#?hl=zh_TW');
  assert.equal(await lang(page), 'zh-TW');
  await open(page, '/#?hl=ar');
  assert.equal(await page.getAttribute('html', 'dir'), 'rtl');
  await pick(page, 'zh');
  await page.waitForSelector('html[lang="zh"]');
  assert.equal(await page.getAttribute('html', 'dir'), null);
  await open(page);
  assert.equal(await lang(page), 'zh');
});

run('登录后：设置里切换不刷新、不重连、不丢草稿，各页面无中文残留，退出后保留', async page => {
  await open(page);
  await login(page);
  await page.locator('#sidepanel .contact-box li').first().click();
  await page.fill('#send-message-input', 'draft to keep');
  await page.waitForTimeout(500);
  await icon(page, '#side-caption-panel', 'settings');
  await icon(page, '#sidepanel', 'tune');
  await shot(page, 'settings-zh');
  const sockets = page.sockets;
  await page.evaluate(() => { window.samePage = true; });
  await pick(page, 'en');
  await page.waitForSelector('html[lang="en"]');
  await page.waitForTimeout(500);
  await shot(page, 'settings-en');
  assert.equal(await page.evaluate(() => window.samePage), true);
  assert.equal(page.sockets, sockets);
  assert.equal(await page.inputValue('#send-message-input'), 'draft to keep');

  const seen = { general: await leftovers(page) };
  await icon(page, '#side-caption-panel', 'arrow_back');
  for (const [name, link] of [['notifications', 'notifications'], ['security', 'security'], ['support', 'contact_support']]) {
    await icon(page, '#sidepanel', link);
    await page.waitForTimeout(200);
    seen[name] = await leftovers(page);
    await icon(page, '#side-caption-panel', 'arrow_back');
  }
  seen.account = await leftovers(page);
  await icon(page, '#side-caption-panel', 'arrow_back');
  await page.waitForSelector('#sidepanel .contact-box li');
  seen.contacts = await leftovers(page);
  await page.locator('#topic-caption-panel a, #topic-caption a', { hasText: 'more_vert' }).first().click();
  await page.waitForTimeout(200);
  seen.menu = await leftovers(page);
  await shot(page, 'chat-en');
  await page.locator('.menu li').first().click();
  await page.waitForTimeout(500);
  seen.info = await leftovers(page);
  await shot(page, 'info-en');
  await icon(page, '#side-caption-panel', 'chat');
  await page.waitForTimeout(500);
  seen.newChat = await leftovers(page);
  await icon(page, '#side-caption-panel', 'arrow_back');
  assert.deepEqual(Object.entries(seen).filter(([, list]) => list.length), []);

  await icon(page, '#side-caption-panel', 'settings');
  await icon(page, '#sidepanel', 'security');
  await icon(page, '#sidepanel', 'exit_to_app');
  await page.waitForSelector('#inputLogin');
  assert.equal(await lang(page), 'en');
  await page.reload({ waitUntil: 'networkidle' });
  await page.waitForSelector('#inputLogin');
  assert.equal(await lang(page), 'en');
});

run('断网提示随语言切换', async (page, context) => {
  await open(page);
  await login(page);
  await icon(page, '#side-caption-panel', 'settings');
  await icon(page, '#sidepanel', 'tune');
  await context.setOffline(true);
  await page.evaluate(() => window.dispatchEvent(new Event('offline')));
  await page.waitForSelector('.info-box.warning');
  await pick(page, 'en');
  await page.waitForSelector('html[lang="en"]');
  await page.waitForTimeout(1500);
  assert.deepEqual(await leftovers(page), []);
  await shot(page, 'offline-en');
});

run('断网时也能切换', async (page, context) => {
  await open(page);
  await context.setOffline(true);
  await pick(page, 'en');
  await page.waitForSelector('html[lang="en"]');
  assert.deepEqual(await leftovers(page), []);
});

run('窄屏登录页不溢出', async page => {
  await page.setViewportSize({ width: 360, height: 700 });
  await open(page);
  await pick(page, 'en');
  await page.waitForSelector('html[lang="en"]');
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth), true);
  await shot(page, 'login-narrow-en');
});

await Promise.all([0, 1, 2].map(async () => {
  while (cases.length) await runCase(cases.shift());
}));
await browser.close();
process.exitCode = failed ? 1 : 0;
