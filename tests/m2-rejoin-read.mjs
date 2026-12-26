// 退群后重新加入且期间没有新消息：未展示的历史不得被报成已读。
// 用法：BASE=… node tests/m2-rejoin-read.mjs [present|missing|late]
//   present 服务端首个应答带 unread（对照）；missing 统计超时/饱和，不带 unread；late 计数晚 3 秒单独到达。
// WEBAPP optionally serves a local build against BASE. Uses only test accounts and fresh groups.
import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { user, group, until } from './lib/tn.mjs';

const base = process.env.BASE || 'http://127.0.0.1:6060';
const project = process.env.PROJECT || 'tinode-lab-mod';
const web = process.env.WEBAPP || base;
const bob = await user('bob', base);
const alice = await user('alice', base);
const browser = await chromium.launch();
const errors = [];
const groups = [];
const reads = new Map();
const mode = process.argv[2] || 'missing';
let strip = false;

async function create(label) {
  const name = await group(bob, [alice], project + ' ' + label + ' ' + Date.now());
  groups.push(name);
  return name;
}

async function publish(name, first, last, edits = {}) {
  for (let start = first; start <= last; start += 8) {
    const batch = [];
    for (let seq = start; seq < start + 8 && seq <= last; seq++) {
      const head = edits[seq] ? {replace: ':' + edits[seq]} : undefined;
      batch.push(bob.pub(name, 'row-' + seq, head).then(ctrl => assert.equal(ctrl.params?.seq, seq)));
    }
    await Promise.all(batch);
  }
}

async function tab() {
  const page = await browser.newPage({locale: 'zh-CN', viewport: {width: 1280, height: 860}});
  page.setDefaultTimeout(10000);
  page.on('pageerror', err => errors.push(err.message));
  page.on('websocket', socket => socket.on('framesent', ({payload}) => {
    const {note} = JSON.parse(payload);
    if (note?.what === 'read') reads.set(note.topic, Math.max(reads.get(note.topic) || 0, note.seq));
  }));
  await page.routeWebSocket(/channels/, ws => {
    const srv = ws.connectToServer();
    srv.onMessage(raw => {
      if (!strip || mode === 'present') return ws.send(raw);
      const m = JSON.parse(raw);
      for (const d of [m.meta?.desc, ...(m.meta?.sub || [])]) {
        if (!d || d.unread === undefined) continue;
        const {seq, read, unread} = d;
        delete d.unread;
        if (mode === 'late' && d === m.meta.desc) {
          setTimeout(() => ws.send(JSON.stringify({meta: {topic: m.meta.topic, ts: m.meta.ts, desc: {seq, read, unread}}})), 3000);
        }
      }
      ws.send(JSON.stringify(m));
    });
  });
  await page.addInitScript(server => {
    const url = new URL(server);
    localStorage.setItem('settings', JSON.stringify({
      serverAddress: url.host, secureConnection: url.protocol === 'https:', transport: 'ws'
    }));
  }, base);
  await page.goto(web);
  await page.fill('#inputLogin', 'alice');
  await page.fill('input[type=password]', 'alice123');
  await page.click('button[type=submit]');
  await page.waitForSelector('#self-avatar');
  return page;
}

async function open(page, name, seq) {
  await page.locator('[data-topic="' + name + '"]').click();
  await page.waitForSelector('[data-synced-to="' + seq + '"][data-sync-state=idle]');
}

try {
  const name = await create('rejoin');
  await publish(name, 1, 300);
  await alice.leave(name);
  const a = await tab(), b = await tab();
  await open(b, name, 300);
  await b.waitForTimeout(2200);
  await open(a, name, 300);
  await a.waitForTimeout(500);
  const before = reads.get(name) || 0;
  assert.ok(before < 100, 'setup: only the first screens were displayed, read=' + before);
  strip = true;
  await a.evaluate(() => { location.hash += '?info=security'; });
  await a.locator('a.danger').filter({hasText: 'exit_to_app'}).click();
  await a.locator('.alert .primary').click();
  await b.getByTestId('topic-revoked').waitFor();
  await b.getByTestId('topic-rejoin').click();
  await b.getByTestId('topic-revoked').waitFor({state: 'detached'});
  await b.waitForSelector('[data-synced-to="300"][data-sync-state=idle]');
  // 逐帧记录真正进入可视区的行与滚动位置，作为“展示过”的独立依据。
  const base0 = reads.get(name) || 0;
  await b.evaluate(() => {
    window.shown = new Set(); window.trace = [];
    const sample = () => {
      const p = document.querySelector('[data-testid="msg-list"]');
      if (p) {
        const box = p.getBoundingClientRect(); let first;
        for (const el of p.querySelectorAll('[data-testid="msg"]')) {
          const r = el.getBoundingClientRect();
          if (r.bottom > box.top && r.top < box.bottom) { window.shown.add(+el.dataset.seq); first ??= +el.dataset.seq; }
        }
        if (window.trace.at(-1) !== first) window.trace.push(first);
      }
      requestAnimationFrame(sample);
    };
    sample();
  });
  await b.waitForTimeout(4000);
  // 只看最近 100 条（201–300）：从 201 连续滚到底。15–200 从未展示，已读不得越过它们。
  await b.locator('[data-seq="201"]').evaluate(el => el.scrollIntoView({block: 'start'}));
  await b.waitForTimeout(300);
  await b.getByTestId('msg-list').hover();
  for (let i = 0; i < 60; i++) { await b.mouse.wheel(0, 250); await b.waitForTimeout(60); }
  await b.waitForTimeout(2200);
  const rows = await b.getByTestId('msg').evaluateAll(l => l.map(e => +e.dataset.seq));
  const after = reads.get(name) || 0;
  const {shown, trace} = await b.evaluate(() => ({shown: [...window.shown], trace: window.trace}));
  const seen = new Set(shown); let never = 0;
  for (let n = base0 + 1; n <= after; n++) if (!seen.has(n)) never++;
  console.log('OBSERVE 首行轨迹', trace.slice(0, 14).join(','), '... 展示过', seen.size, '已读范围内从未展示', never);
  console.log('OBSERVE', mode, 'read', before, '->', after, 'rows', rows[0] + '-' + rows.at(-1), 'divider', await b.getByTestId('unread-divider').count());
  const okRead = after <= 200;
  console.log(okRead ? 'PASS' : 'FAIL', mode, 'rejoin must not report undisplayed messages as read');
  process.exitCode = okRead ? 0 : 1;
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
  for (const topic of groups) await bob.req('del', {topic, what: 'topic', hard: true}).catch(() => {});
  alice.close();
  bob.close();
}
