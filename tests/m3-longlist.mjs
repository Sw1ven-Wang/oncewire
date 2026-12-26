// T09. Run from the repository root. Set ORIGINAL to also measure the pre-M3 web build.
import assert from 'node:assert/strict';
import {chromium} from 'playwright';
import {user, group} from './lib/tn.mjs';

const base = process.env.BASE || 'http://127.0.0.1:6060';
const project = process.env.PROJECT || 'tinode-lab-mod';
const web = process.env.WEBAPP || base;
const image = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=';
const drafty = {mime: 'text/x-drafty'};
function content(n) {
  const label = 'row-' + n;
  switch (n % 20) {
    case 1: return [label + ' ' + '一段会随窗口宽度重新换行的长消息。'.repeat(32)];
    case 3: {
      const txt = label + ' const answer = 42; '.repeat(8);
      return [{txt, fmt: [{at: 0, len: txt.length, tp: 'CO'}]}, drafty];
    }
    case 5: return [{txt: ' ' + label, fmt: [{at: 0, len: 1, key: 0}],
      ent: [{tp: 'IM', data: {mime: 'image/png', val: image, width: 200, height: 120}}]}, drafty];
    case 7: return [{txt: label, fmt: [{at: -1, len: 0, key: 0}],
      ent: [{tp: 'EX', data: {mime: 'text/plain', val: 'YWJj', name: label + '.txt', size: 3}}]}, drafty];
    case 9: return [label + ' edited', {replace: ':' + (n - 1)}];
    default: return [label];
  }
}

async function seed(owner, name) {
  for (let first = 1; first <= 10000; first += 25) {
    await Promise.all(Array.from({length: 25}, async (_, i) => {
      const seq = first + i;
      const [body, head] = content(seq);
      const reply = await owner.pub(name, body, head, 15000);
      assert.equal(reply.params?.seq, seq);
    }));
  }
}

async function measure(browser, url, groupName, baseline, owner) {
  const page = await browser.newPage({locale: 'zh-CN', viewport: {width: 1280, height: 780}});
  const errors = [];
  const reads = [];
  page.on('websocket', ws => ws.on('framesent', ({payload}) => {
    const {note} = JSON.parse(payload);
    if (note?.topic === groupName && note.what === 'read') reads.push(note.seq);
  }));
  page.on('pageerror', e => errors.push(e.message));
  await page.addInitScript(server => {
    const addr = new URL(server);
    localStorage.setItem('settings', JSON.stringify({
      serverAddress: addr.host, secureConnection: addr.protocol === 'https:', transport: 'ws'
    }));
    window.tasks = [];
    new PerformanceObserver(list => window.tasks.push(...list.getEntries().map(t => t.duration)))
      .observe({type: 'longtask'});
  }, base);
  await page.goto(url);
  await page.fill('#inputLogin', 'bob');
  await page.fill('input[type=password]', 'bob123');
  await page.click('button[type=submit]');
  await page.waitForSelector('#self-avatar');
  await page.evaluate(name => {
    const original = tinode.Tinode.prototype.getTopic;
    tinode.Tinode.prototype.getTopic = function(id) {
      const result = original.call(this, id);
      if (id === name) window.chat = result;
      return result;
    };
    window.tasks = [];
    window.maxRows = 0;
    new MutationObserver(() => {
      window.maxRows = Math.max(window.maxRows, document.querySelectorAll('[data-testid=msg]').length);
    }).observe(document.body, {subtree: true, childList: true});
    window.anchor = () => {
      const panel = document.querySelector('#messages-panel');
      const top = panel.getBoundingClientRect().top;
      const row = [...panel.querySelectorAll('[data-testid=msg]')].find(el => el.getBoundingClientRect().bottom > top);
      return row && {seq: +row.dataset.seq, offset: row.getBoundingClientRect().top - top};
    };
  }, groupName);
  await page.locator('[data-topic="' + groupName + '"]').click();
  await page.waitForSelector('[data-synced-to="10000"][data-sync-state=idle]');
  const panel = page.getByTestId('msg-list');
  const load = page.getByTestId('load-older');
  const shifts = {};
  const settle = () => page.evaluate(() => new Promise(resolve =>
    requestAnimationFrame(() => requestAnimationFrame(() => requestAnimationFrame(() => resolve())))));
  async function check(label, action) {
    await settle();
    const before = await page.evaluate(() => window.anchor());
    await action();
    await settle();
    const after = await page.evaluate(() => window.anchor());
    shifts[label] = {before, after, delta: before?.seq === after?.seq ?
      Math.abs(before.offset - after.offset) : Infinity};
  }
  async function older() {
    const min = await page.evaluate(() => window.chat.minMsgSeq());
    await load.click();
    await page.waitForFunction(n => window.chat.minMsgSeq() < n &&
      document.querySelector('#messages-panel').dataset.syncState === 'idle', min);
  }
  await panel.evaluate(el => { el.scrollTop = el.scrollHeight / 2; });
  await check('prepend', older);
  for (let i = 0; i < 100 && await load.isVisible(); i++) {
    if (i === 4) {
      await panel.evaluate(el => { el.scrollTop = el.scrollHeight / 2; });
      await check('middlePrepend', older);
    } else {
      await older();
    }
  }
  await settle();
  assert.equal(await page.evaluate(() => chat.minMsgSeq()), 1);
  assert.equal(await page.evaluate(() => chat.messageCount()), 10000);
  await panel.evaluate(el => { el.scrollTop = el.scrollHeight / 2; });
  await settle();
  // Re-deliver a real cached history frame out of order above the reader.
  await page.evaluate(() => {
    const seq = window.anchor().seq;
    const msg = [...document.querySelectorAll('[data-testid=msg]')].reverse()
      .find(el => +el.dataset.seq < seq - 3 && +el.dataset.seq % 20 === 1);
    const id = +msg.dataset.seq;
    window.late = chat.findMessage(id);
    chat.flushMessage(id);
    chat.onData();
  });
  await check('insert', () => page.evaluate(() => chat._routeData(window.late)));
  await check('image', () => page.evaluate(async () => {
    const seq = window.anchor().seq;
    const img = [...document.querySelectorAll('[data-testid=msg] img')].reverse()
      .find(el => +el.closest('[data-seq]').dataset.seq < seq && +el.closest('[data-seq]').dataset.seq % 20 === 5);
    if (!img) throw new Error('No image above anchor');
    await new Promise(resolve => setTimeout(resolve, 80));
    const old = img.getBoundingClientRect().height;
    // Decode the full image after a smaller thumbnail has been laid out.
    const full = document.createElement('canvas');
    full.width = 200;
    full.height = 360;
    img.loading = 'eager';
    img.style.height = 'auto';
    img.style.maxHeight = 'none';
    img.src = full.toDataURL('image/png');
    await img.decode();
    if (img.getBoundingClientRect().height < old + 100) throw new Error('Image did not grow');
  }));
  await check('resize', () => page.setViewportSize({width: 850, height: 780}));
  if (!baseline && owner) {
    await check('arrival', async () => {
      await owner.pub(groupName, 'new while reading');
      await page.getByTestId('new-message-count').waitFor();
      assert.equal(await page.getByTestId('new-message-count').innerText(), '1');
    });
  }
  const cdp = await page.context().newCDPSession(page);
  await cdp.send('HeapProfiler.collectGarbage');
  const heap = await cdp.send('Runtime.getHeapUsage');
  const result = await page.evaluate(() => ({
    rows: document.querySelectorAll('[data-testid=msg]').length, peakRows: window.maxRows,
    nodes: document.querySelectorAll('#scroller *').length,
    longTasks: tasks.length, maxTaskMs: Math.max(0, ...tasks), totalTaskMs: tasks.reduce((s, t) => s + t, 0)
  }));
  result.heapMiB = Math.ceil(heap.usedSize / 1048576);
  console.log(JSON.stringify({baseline, result, shifts, errors: errors.slice(0, 3)}));
  if (!baseline) {
    assert.deepEqual(errors, []);
    assert.ok(result.peakRows <= 240 && result.rows <= 120 && result.nodes <= 2400);
    assert.ok(result.heapMiB < 180 && result.maxTaskMs < 600 && result.totalTaskMs < 4000);
    for (const [label, data] of Object.entries(shifts)) assert.ok(data.delta <= 2, label);
    await panel.focus();
    await page.keyboard.press('Control+f');
    const search = page.locator('.message-find input');
    await search.fill('row-8764');
    await search.press('Enter');
    await page.locator('[data-seq="8764"]').waitFor();
    await page.waitForTimeout(1700);
    assert.deepEqual(reads, [], 'overscan and jumps must not acknowledge skipped history');
    await search.press('Escape');
    await page.locator('[data-seq="8764"]').click({modifiers: ['Control']});
    await page.locator('[data-seq="8766"]').click({modifiers: ['Shift']});
    assert.equal(await page.locator('.message-selected').count(), 3);
    await page.keyboard.press('Escape');
    await page.getByTestId('jump-latest').click();
    await settle();
    if (owner) {
      await owner.pub(groupName, 'follow at end');
      await page.locator('[data-seq="10002"]').waitFor();
      await settle();
    }
    assert.ok(await panel.evaluate(p => p.scrollHeight - p.scrollTop - p.clientHeight <= 2));
    assert.deepEqual(errors, []);
    console.log('PASS anchors, virtualized search, selection, unread barrier, new message count and bottom follow');
  }
  await page.close();
}

const alice = await user('alice', base), bob = await user('bob', base);
const name = await group(alice, [bob], project + ' T09 ' + Date.now());
const browser = await chromium.launch();
try {
  await bob.leave(name);
  await seed(alice, name);
  if (process.env.ORIGINAL) await measure(browser, process.env.ORIGINAL, name, true);
  await measure(browser, web, name, false, alice);
} finally {
  await browser.close();
  await alice.req('del', {topic: name, what: 'topic', hard: true});
  alice.close();
  bob.close();
}
