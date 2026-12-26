// 滚动后、滚动事件派发前恰好重绘（新消息、已读回执等），阅读位置不得被拉回旧处。
import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { user, group } from './lib/tn.mjs';
const base = process.env.BASE || 'http://127.0.0.1:6060';
const alice = await user('alice', base), bob = await user('bob', base);
const name = await group(bob, [alice], '滚动竞态 ' + Date.now());
const browser = await chromium.launch();
let bad = 0;
try {
  await alice.leave(name);
  for (let i = 0; i < 300; i += 10) await Promise.all(Array.from({length: 10}, (_, k) => bob.pub(name, 'row-' + (i + k + 1))));
  const page = await browser.newPage({locale: 'zh-CN', viewport: {width: 1280, height: 800}});
  await page.goto(base);
  await page.fill('#inputLogin', 'alice'); await page.fill('input[type=password]', 'alice123'); await page.click('button[type=submit]');
  await page.waitForSelector('#self-avatar');
  await page.evaluate(n => { const g = tinode.Tinode.prototype.getTopic; tinode.Tinode.prototype.getTopic = function(id) { const t = g.call(this, id); if (id === n) window.chat = t; return t; }; }, name);
  await page.locator('[data-topic="' + name + '"]').click();
  await page.waitForSelector('[data-synced-to="300"][data-sync-state=idle]');
  await page.waitForTimeout(500);
  for (const target of [201, 60, 250]) {
    const first = await page.evaluate(async seq => {
      const p = document.querySelector('[data-testid="msg-list"]');
      p.querySelector('[data-seq="' + seq + '"]').scrollIntoView({block: 'start'});
      window.chat.onData();
      await Promise.resolve();
      await new Promise(r => setTimeout(r, 300));
      const top = p.getBoundingClientRect().top;
      return +[...p.querySelectorAll('[data-testid="msg"]')].find(e => e.getBoundingClientRect().bottom > top + 1).dataset.seq;
    }, target);
    const ok = Math.abs(first - target) <= 1; if (!ok) bad++;
    console.log(ok ? 'PASS' : 'FAIL', '滚到', target, '重绘后首行', first);
  }
} finally {
  await browser.close();
  await bob.req('del', {topic: name, what: 'topic', hard: true}).catch(() => {});
  alice.close(); bob.close();
}
process.exit(bad ? 1 : 0);
