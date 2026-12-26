// BASE=http://127.0.0.1:6060 PROJECT=tinode-lab-mod node tests/m2-edit-read.mjs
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
  const tail = await create('tail');
  await publish(tail, 1, 100);
  alice.note(tail, 'read', 100);
  await until(async () => (await alice.req('get', {topic: tail, what: 'desc'})).desc?.read === 100);
  await alice.leave(tail);
  await publish(tail, 101, 101, {101: 1});

  const edited = await create('edits');
  await alice.leave(edited);
  await publish(edited, 1, 100, {2: 1, 3: 1, 50: 20});

  const large = await create('large');
  await publish(large, 1, 1);
  await alice.leave(large);
  const a = await tab();
  await open(a, tail, 101);
  assert.equal(await a.locator('[data-seq="1"]').count(), 0);
  assert.equal(await a.getByTestId('unread-divider').count(), 0);
  await until(() => reads.get(tail) === 101, 6000, 'trailing edit receipt');
  console.log('PASS trailing edit of unloaded row');

  await open(a, edited, 100);
  assert.match(await a.locator('[data-seq="1"]').innerText(), /row-3/);
  assert.equal(await a.getByTestId('msg').count(), 97);
  assert.equal(await a.locator('[data-testid="unread-divider"] + [data-testid="msg"]').getAttribute('data-seq'), '1');
  await until(() => reads.get(edited) >= 4, 6000, 'read past two edits');
  await a.locator('[data-seq="14"]').evaluate(el => el.scrollIntoView({block: 'start'}));
  await until(() => reads.get(edited) >= 20, 6000, 'read first edited row');
  const before = reads.get(edited);
  assert.ok(before < 49);
  await a.getByTestId('jump-latest').click();
  await a.waitForTimeout(1800);
  await a.locator('[data-seq="51"]').evaluate(el => el.scrollIntoView({block: 'start'}));
  await a.waitForTimeout(1900);
  assert.equal(reads.get(edited), before);
  console.log('PASS offline edits, jump and scroll preserve unseen gap at', before + 1);

  await open(a, large, 1);
  await open(a, tail, 101);
  const b = await tab();
  await open(b, tail, 101);
  await a.evaluate(() => { location.hash += '?info=security'; });
  await a.locator('a.danger').filter({hasText: 'exit_to_app'}).click();
  await a.locator('.alert .primary').click();
  await b.getByTestId('topic-revoked').waitFor();
  await b.getByTestId('topic-rejoin').click();
  await b.getByTestId('topic-revoked').waitFor({state: 'detached'});
  await b.waitForSelector('[data-synced-to="101"][data-sync-state=idle]');
  console.log('PASS second tab rejoined without reload');
  await b.close();

  await publish(large, 2, 2101);
  // Exercise the non-scrolling fallback with a viewport taller than one page.
  await a.setViewportSize({width: 1024, height: 6200});
  await open(a, large, 2101);
  await a.getByTestId('history-older-hint').waitFor();
  assert.equal(await a.locator('[data-seq="1"]').count(), 0);
  assert.equal(await a.getByTestId('msg').count(), 100);
  assert.ok(await a.getByTestId('msg-list').evaluate(p => p.clientHeight >= p.scrollHeight));
  await a.getByTestId('load-older').click();
  await a.locator('[data-seq="1902"]').waitFor();
  await a.waitForTimeout(1900);
  assert.ok((reads.get(large) || 0) <= 1);
  assert.deepEqual(errors, []);
  console.log('PASS 2100 new messages, clipped window, older history and read barrier');
} finally {
  await browser.close();
  for (const topic of groups) await bob.req('del', {topic, what: 'topic', hard: true}).catch(() => {});
  alice.close();
  bob.close();
}
