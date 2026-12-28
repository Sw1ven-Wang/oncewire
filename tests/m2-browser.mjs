// M2 浏览器端独立验收套件（T06 1000+100 滚动补齐与丢尾对账、T07 多端已读/后台/失焦/半屏不超报、T08 移出提示、R2 搜索重入、R3 置顶跳转）
// 运行：PROJECT=tinode-lab-mod BASE=http://127.0.0.1:6060 node tests/m2-browser.mjs
import { mkdirSync } from 'node:fs';
import { chromium } from 'playwright';
import { user, group, sql, sleep, until, cmid, CMID } from './lib/tn.mjs';

const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const PROJECT = process.env.PROJECT || 'tinode-lab-mod';
const EVIDENCE_DIR = process.env.EVIDENCE_DIR || 'reports/evidence/m2';
const JSON_OUT = process.argv.includes('--json');

mkdirSync(EVIDENCE_DIR, { recursive: true });

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

function q(query) {
  return sql(query, PROJECT);
}

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

function dbVisibleSeqs(topic, readerUser = 'bob') {
  const out = q(`
    SELECT m.seqid
    FROM messages m
    WHERE m.topic = '${topic}'
      AND m.deletedat IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM dellog d
        WHERE d.topic = m.topic
          AND d.deletedfor IN (0, (SELECT userid FROM auth WHERE uname='basic:${readerUser}' LIMIT 1))
          AND m.seqid >= d.low AND m.seqid < d.hi
      )
    ORDER BY m.seqid ASC
  `);
  if (!out) return [];
  return out.split('\n').filter(Boolean).map(Number);
}

function dbReadSeq(topic, readerUser = 'bob') {
  const out = q(`
    SELECT s.readseqid
    FROM subscriptions s
    JOIN auth a ON a.userid = s.userid
    WHERE s.topic = '${topic}' AND a.uname = 'basic:${readerUser}'
    LIMIT 1
  `);
  return out === '' ? null : Number(out);
}

async function publishBatch(sender, topic, count, prefix, batchSize = 25) {
  const seqs = [];
  for (let i = 0; i < count; i += batchSize) {
    const chunk = [];
    for (let j = i; j < Math.min(i + batchSize, count); j++) {
      chunk.push(
        sender.pub(topic, `${prefix}-${j + 1}`, { [CMID]: cmid() }, 10000).then(c => {
          assert(c.code === 202 && c.params?.seq, `pub failed: ${JSON.stringify(c)}`);
          return c.params.seq;
        })
      );
    }
    const res = await Promise.all(chunk);
    seqs.push(...res);
  }
  return seqs;
}

async function loginPage(browser, username, opts = {}) {
  const ctx = await browser.newContext({
    locale: 'zh-CN',
    viewport: opts.viewport || { width: 1280, height: 760 },
  });
  const page = await ctx.newPage();
  page.setDefaultTimeout(12000);
  if (opts.initScript) {
    await page.addInitScript(opts.initScript);
  }
  if (opts.beforeGoto) {
    await opts.beforeGoto(page, ctx);
  }
  await page.goto(BASE, { waitUntil: 'networkidle' });
  await page.waitForSelector('#inputLogin', { timeout: 10000 });
  await page.fill('#inputLogin', username);
  await page.fill('input[type="password"]', username + '123');
  await page.click('button[type="submit"]');
  await page.waitForSelector('#self-avatar', { timeout: 12000 });
  await page.waitForTimeout(300);
  return { ctx, page };
}

const results = [];
const cleanupTopics = [];

async function runCase(id, name, fn) {
  const t0 = performance.now();
  try {
    const detail = await fn();
    const ms = Math.round(performance.now() - t0);
    results.push({ id, name, status: 'PASS', ms, detail: detail || '' });
    if (!JSON_OUT) console.log(`[PASS] ${id} ${name} (${ms}ms) ${detail || ''}`);
  } catch (err) {
    const ms = Math.round(performance.now() - t0);
    results.push({ id, name, status: 'FAIL', ms, error: err.message });
    if (!JSON_OUT) console.log(`[FAIL] ${id} ${name} (${ms}ms): ${err.message}`);
  }
}

const buildId = await getBuildId();
if (!JSON_OUT) {
  console.log(`=== M2 Browser Acceptance | BASE=${BASE} PROJECT=${PROJECT} BUILD=${buildId} ===`);
}

const browser = await chromium.launch({ headless: true });
const alice = await user('alice', BASE);
const bobProto = await user('bob', BASE);
const carol = await user('carol', BASE);

// =========================================================================
// B_T06: Offline 1,000 msgs + 100 during backfill + hard/soft deletes + out-of-order + lost last push reconcile + scroll-load all backlog + 1-to-1 DB match + bounded get count
// =========================================================================
await runCase('B_T06_offline_1000_plus_100_scroll_reconcile', 'T06 浏览器：离线1000+补拉中100+硬软删+乱序+丢尾推送对账+上滚全量核对DB+请求有上限', async () => {
  const g = await group(alice, [bobProto, carol], 'M2-B-T06-' + Date.now().toString().slice(-4));
  cleanupTopics.push({ owner: alice, topic: g });

  // 5 seed messages; Bob soft-deletes 2..3; then Bob goes offline
  await publishBatch(alice, g, 5, 'bseed', 5);
  assert((await bobProto.req('del', { topic: g, what: 'msg', hard: false, delseq: [{ low: 2, hi: 4 }] })).code === 200, 'soft del failed');
  await bobProto.leave(g);

  // Publish 1,000 offline messages (500 Alice + 500 Carol)
  await Promise.all([
    publishBatch(alice, g, 500, 'boff-a', 25),
    publishBatch(carol, g, 500, 'boff-c', 25),
  ]);
  for (const [low, hi] of [[10, 16], [500, 506], [990, 993]]) {
    assert((await alice.req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low, hi }] })).code === 200, 'hard del failed');
  }

  // Track WS get-data requests, inject one out-of-order live pair, and drop the final sentinel push!
  let getDataReqs = 0;
  let dropSentinelText = null;
  let droppedSentinel = false;
  let holdFirstLiveData = null;
  let swappedOutOfOrder = false;

  const { ctx, page } = await loginPage(browser, 'bob', {
    initScript: () => {
      // Allow test to flip document.hidden / visibilityState to simulate returning to foreground
      window.__qaHidden = false;
      Object.defineProperty(document, 'hidden', { configurable: true, get: () => window.__qaHidden });
      Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => (window.__qaHidden ? 'hidden' : 'visible') });
    },
    beforeGoto: async (p) => {
      await p.routeWebSocket(/\/v0\/channels/, ws => {
        const srv = ws.connectToServer();
        ws.onMessage(raw => {
          if (typeof raw === 'string') {
            try {
              const m = JSON.parse(raw);
              if (m.get && m.get.topic === g && m.get.what === 'data') {
                getDataReqs++;
              }
            } catch {}
          }
          srv.send(raw);
        });
        srv.onMessage(raw => {
          if (typeof raw === 'string') {
            try {
              const m = JSON.parse(raw);
              if (m.data && m.data.topic === g) {
                const body = String(m.data.content || '');
                // Drop sentinel push (and its me pres msg) to test lost-last-push reconciliation!
                if (dropSentinelText && body.includes(dropSentinelText)) {
                  droppedSentinel = true;
                  return;
                }
                // Inject one out-of-order live pair (delay first live-a msg until next arrives)
                if (!swappedOutOfOrder && body.startsWith('blive-a-')) {
                  if (!holdFirstLiveData) {
                    holdFirstLiveData = raw;
                    return;
                  } else {
                    swappedOutOfOrder = true;
                    ws.send(raw);
                    ws.send(holdFirstLiveData);
                    holdFirstLiveData = null;
                    return;
                  }
                }
              }
              if (dropSentinelText && m.pres && m.pres.topic === 'me' && m.pres.src === g && m.pres.what === 'msg') {
                return; // Also drop me-topic msg pres so discovery MUST rely on foreground desc reconciliation!
              }
            } catch {}
          }
          ws.send(raw);
        });
      });
    },
  });

  try {
    // Open group g in Bob's browser
    const contact = page.locator(`[data-testid="contact"][data-topic="${g}"]`);
    await contact.waitFor({ state: 'visible', timeout: 12000 });
    await contact.click();

    // Immediately while initial backfill is running, publish 100 MORE messages + 2 hard deletes!
    const liveTask = (async () => {
      const sA = await publishBatch(alice, g, 50, 'blive-a', 10);
      const sC = await publishBatch(carol, g, 50, 'blive-c', 10);
      const all = [...sA, ...sC].sort((a, b) => a - b);
      const delStart = all[20];
      await alice.req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low: delStart, hi: delStart + 2 }] });
      return all[all.length - 1];
    })();

    const maxLiveSeq = await liveTask;
    await page.waitForSelector(`[data-testid="msg-list"][data-synced-to="${maxLiveSeq}"][data-sync-state="idle"]`, { timeout: 25000 });

    // Now test "last push lost" discovered via foreground desc reconciliation!
    dropSentinelText = 'LOST-LAST-PUSH-' + Date.now();
    const sentinelPub = await alice.pub(g, dropSentinelText, { [CMID]: cmid() });
    const sentinelSeq = sentinelPub.params.seq;
    await sleep(400);
    assert(droppedSentinel, 'expected WS route to have dropped the last push frame');
    assert(await page.locator(`[data-testid="msg"][data-seq="${sentinelSeq}"]`).count() === 0,
      'sentinel message should NOT be present before reconciliation');

    // Clear drop filter so reconciliation get-data succeeds, then simulate tab background -> foreground!
    dropSentinelText = null;
    await page.evaluate(() => {
      window.__qaHidden = true;
      document.dispatchEvent(new Event('visibilitychange'));
      window.__qaHidden = false;
      document.dispatchEvent(new Event('visibilitychange'));
      window.dispatchEvent(new Event('focus'));
    });

    await page.waitForSelector(`[data-testid="msg-list"][data-synced-to="${sentinelSeq}"][data-sync-state="idle"]`, { timeout: 12000 });
    await page.locator(`[data-testid="msg"][data-seq="${sentinelSeq}"]`).waitFor({ timeout: 8000 });

    // Scroll up / load older messages until ALL visible backlog back to first DB visible seq is loaded in DOM!
    const dbVisible = dbVisibleSeqs(g, 'bob');
    const firstExpectedSeq = dbVisible[0];
    for (let iter = 0; iter < 30; iter++) {
      const domMin = await page.locator('[data-testid="msg"]').evaluateAll(els => {
        const seqs = els.map(e => Number(e.dataset.seq)).filter(n => n > 0 && n < 200000000);
        return seqs.length ? Math.min(...seqs) : Infinity;
      });
      if (domMin <= firstExpectedSeq) break;

      const loadBtn = page.getByTestId('load-older');
      if (await loadBtn.isVisible().catch(() => false)) {
        await loadBtn.click();
      } else {
        await page.getByTestId('msg-list').evaluate(el => { el.scrollTop = 0; });
        await page.getByTestId('msg-list').hover();
        await page.mouse.wheel(0, -1500);
      }
      await page.waitForTimeout(350);
    }

    await page.waitForSelector(`[data-testid="msg-list"][data-sync-state="idle"]`, { timeout: 10000 });

    // Check quiescence: wait 2.2s and confirm 0 further get-data requests
    const getCountBeforeIdle = getDataReqs;
    await page.waitForTimeout(2200);
    assert(getDataReqs === getCountBeforeIdle, `get data kept firing during idle: ${getCountBeforeIdle} -> ${getDataReqs}`);
    assert(getDataReqs <= 35, `get data request count exceeded ceiling (<=35): got ${getDataReqs}`);

    // Extract ALL rendered msg seqs and compare 1-to-1 with MySQL visible set!
    const renderedSeqs = await page.locator('[data-testid="msg"]').evaluateAll(els =>
      els.map(e => Number(e.dataset.seq)).filter(n => n > 0 && n < 200000000)
    );
    const uniqueRendered = [...new Set(renderedSeqs)].sort((a, b) => a - b);
    assert(renderedSeqs.length === uniqueRendered.length,
      `duplicate message bubbles in DOM! total=${renderedSeqs.length} unique=${uniqueRendered.length}`);
    assert(
      uniqueRendered.length === dbVisible.length && uniqueRendered.every((s, i) => s === dbVisible[i]),
      `DOM visible seqs mismatch DB! dom=${uniqueRendered.length} (${uniqueRendered[0]}..${uniqueRendered.at(-1)}) vs db=${dbVisible.length} (${dbVisible[0]}..${dbVisible.at(-1)}), firstDiff=${uniqueRendered.find((s, i) => s !== dbVisible[i]) ?? dbVisible[uniqueRendered.length]}`
    );

    await page.screenshot({ path: `${EVIDENCE_DIR}/t06-browser-synced.png` });
    return `topic=${g} domMatchDB=${uniqueRendered.length}/${dbVisible.length} outOfOrderSwapped=${swappedOutOfOrder} lostLastRecovered=seq:${sentinelSeq} getReqs=${getDataReqs}(idle+0)`;
  } finally {
    await ctx.close();
  }
});

// =========================================================================
// B_T07: Background tab & unfocused window do NOT clear unread; partial scroll does NOT over-report; Device 1 finishes reading -> Device 2 unread updates
// =========================================================================
await runCase('B_T07_multidevice_bg_blur_partial_scroll', 'T07 浏览器：后台标签页与失焦窗口不清未读、半屏滚动不超报、设备1读完设备2角标更新', async () => {
  const g = await group(alice, [bobProto], 'M2-B-T07-' + Date.now().toString().slice(-4));
  cleanupTopics.push({ owner: alice, topic: g });
  await publishBatch(alice, g, 40, 'bt07', 20);
  await bobProto.leave(g);

  // 1) Background hidden tab MUST NOT send read note or clear unread
  const bgReads = [];
  const bg = await loginPage(browser, 'bob', {
    initScript: () => {
      Object.defineProperty(document, 'hidden', { configurable: true, get: () => true });
      Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => 'hidden' });
    },
    beforeGoto: p => {
      p.on('websocket', ws => ws.on('framesent', ({ payload }) => {
        try { const { note } = JSON.parse(payload); if (note?.what === 'read' && note.topic === g) bgReads.push(note.seq); } catch {}
      }));
    },
  });
  try {
    await bg.page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
    await bg.page.waitForSelector(`[data-testid="msg-list"][data-synced-to="40"][data-sync-state="idle"]`, { timeout: 10000 });
    await bg.page.waitForTimeout(2400);
    assert(bgReads.length === 0, `background hidden tab sent read notes: ${JSON.stringify(bgReads)}`);
    assert(dbReadSeq(g, 'bob') === 0, `background tab mutated DB readseqid=${dbReadSeq(g, 'bob')}`);
  } finally {
    await bg.ctx.close();
  }

  // 2) Unfocused visible window (hasFocus=false) MUST NOT send read note or clear unread
  const blurReads = [];
  const blur = await loginPage(browser, 'bob', {
    initScript: () => {
      Document.prototype.hasFocus = () => false;
    },
    beforeGoto: p => {
      p.on('websocket', ws => ws.on('framesent', ({ payload }) => {
        try { const { note } = JSON.parse(payload); if (note?.what === 'read' && note.topic === g) blurReads.push(note.seq); } catch {}
      }));
    },
  });
  try {
    await blur.page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
    await blur.page.waitForSelector(`[data-testid="msg-list"][data-synced-to="40"][data-sync-state="idle"]`, { timeout: 10000 });
    await blur.page.waitForTimeout(2400);
    assert(blurReads.length === 0, `unfocused window sent read notes: ${JSON.stringify(blurReads)}`);
    assert(dbReadSeq(g, 'bob') === 0, `unfocused window mutated DB readseqid=${dbReadSeq(g, 'bob')}`);
  } finally {
    await blur.ctx.close();
  }

  // 3) Two devices: Device 1 partial scroll does NOT over-report; Device 1 finishes reading -> Device 2 sidebar unread updates to 0
  let dev1MaxRead = 0;
  const [dev1, dev2] = await Promise.all([
    loginPage(browser, 'bob', {
      viewport: { width: 1280, height: 680 },
      beforeGoto: p => {
        p.on('websocket', ws => ws.on('framesent', ({ payload }) => {
          try { const { note } = JSON.parse(payload); if (note?.what === 'read' && note.topic === g) dev1MaxRead = Math.max(dev1MaxRead, note.seq); } catch {}
        }));
      },
    }),
    loginPage(browser, 'bob', { viewport: { width: 1280, height: 680 } }),
  ]);

  try {
    // Device 2 initially sees unread=40 in sidebar
    const dev2Contact = dev2.page.locator(`[data-testid="contact"][data-topic="${g}"]`);
    await dev2Contact.waitFor({ state: 'visible', timeout: 10000 });
    const dev2InitialUnread = await dev2Contact.getAttribute('data-unread');
    assert(dev2InitialUnread === '40', `dev2 initial unread expected 40, got ${dev2InitialUnread}`);

    // Device 1 opens g -> lands on first unread (seq 1); only first screen (~1..10) visible!
    await dev1.page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
    await dev1.page.waitForSelector(`[data-testid="msg-list"][data-synced-to="40"][data-sync-state="idle"]`, { timeout: 10000 });
    await until(() => dev1MaxRead > 0, 5000, 'dev1 initial partial read');
    await dev1.page.waitForTimeout(1800);
    const readPartial1 = dev1MaxRead;
    assert(readPartial1 > 0 && readPartial1 < 25, `initial open over-reported read! expected <25, got ${readPartial1}`);

    // Scroll continuously partway (to ~seq 20, NOT bottom 40)
    await dev1.page.getByTestId('msg-list').hover();
    for (let i = 0; i < 6; i++) {
      await dev1.page.mouse.wheel(0, 120);
      await dev1.page.waitForTimeout(60);
    }
    await dev1.page.waitForTimeout(2000);
    const readPartial2 = dev1MaxRead;
    // The limit is the last row on the screen, whatever the height of a row is.
    const lastShown = await dev1.page.getByTestId('msg-list').evaluate(panel => Math.max(
      ...[...panel.querySelectorAll('[data-testid=msg]')]
        .filter(row => row.getBoundingClientRect().top < panel.getBoundingClientRect().bottom).map(row => +row.dataset.seq)));
    assert(lastShown < 40, `half-scroll reached the end: ${lastShown}`);
    assert(readPartial2 >= readPartial1 && readPartial2 <= lastShown, `half-scroll over-reported read! last shown ${lastShown}, got ${readPartial2}`);

    // Now scroll smoothly all the way to the bottom (seq 40)
    for (let i = 0; i < 35; i++) {
      await dev1.page.mouse.wheel(0, 150);
      await dev1.page.waitForTimeout(45);
    }
    await until(() => dev1MaxRead === 40 && dbReadSeq(g, 'bob') === 40, 8000, 'dev1 full read=40');

    // Device 2 unread badge MUST update to 0 automatically!
    await until(async () => (await dev2Contact.getAttribute('data-unread')) === '0', 8000, 'dev2 unread updated to 0');
    await dev2.page.screenshot({ path: `${EVIDENCE_DIR}/t07-multidevice-read.png` });

    return `topic=${g} bgReads=0 blurReads=0 partial1=${readPartial1} partial2=${readPartial2} final=40 dev2Unread=40->0`;
  } finally {
    await dev1.ctx.close();
    await dev2.ctx.close();
  }
});

// =========================================================================
// B_T08: Evicted member UI shows "你已不在此会话中" & clears in-memory messages
// =========================================================================
await runCase('B_T08_evicted_ui', 'T08 浏览器：被移出群后展示失权提示、清空内存消息、停止同步', async () => {
  const g = await group(alice, [bobProto], 'M2-B-T08-' + Date.now().toString().slice(-4));
  cleanupTopics.push({ owner: alice, topic: g });
  await publishBatch(alice, g, 3, 'bt08', 3);

  const bobUi = await loginPage(browser, 'bob');
  try {
    await bobUi.page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
    await bobUi.page.waitForSelector(`[data-testid="msg-list"][data-synced-to="3"][data-sync-state="idle"]`, { timeout: 10000 });
    assert((await bobUi.page.getByTestId('msg').count()) === 3, 'expected 3 messages visible before kick');

    // Alice removes Bob
    assert((await alice.req('del', { topic: g, what: 'sub', user: bobProto.uid })).code === 200, 'kick failed');

    const revoked = bobUi.page.getByTestId('topic-revoked');
    await revoked.waitFor({ state: 'visible', timeout: 8000 });
    const revokedText = await revoked.innerText();
    assert(revokedText.includes('你已不在此会话中'), `unexpected revoked banner text: "${revokedText}"`);
    assert((await bobUi.page.getByTestId('msg').count()) === 0, 'in-memory messages were not cleared after eviction');

    await bobUi.page.screenshot({ path: `${EVIDENCE_DIR}/t08-evicted.png` });
    return `topic=${g} banner="你已不在此会话中" msgsCleared=0`;
  } finally {
    await bobUi.ctx.close();
  }
});

// =========================================================================
// B_R2 (Known open issue R2 from m2-review-3.md): Rejoin via search after receiving gone while topic not open -> input box must be enabled & sendable
// =========================================================================
await runCase('B_R2_search_rejoin_input_enabled', 'R2 回归检查：未打开会话时收到退群通知，再经搜索重入后输入框可用', async () => {
  const tag = 'qar2' + Date.now().toString(36);
  const title = 'M2-R2-' + tag;
  const subNew = await alice.sub('new' + cmid().slice(0, 8), {
    set: {
      desc: { public: { fn: title }, defacs: { auth: 'JRWPS', anon: 'N' } },
      tags: [tag],
    },
  });
  assert(subNew.code < 300, `create tagged group failed: ${JSON.stringify(subNew)}`);
  const g = subNew.topic;
  cleanupTopics.push({ owner: alice, topic: g });
  assert((await alice.req('set', { topic: g, sub: { user: bobProto.uid, mode: 'JRWPS' } })).code < 300, 'invite bob failed');
  assert((await bobProto.sub(g)).code < 300, 'bob join failed');
  await alice.pub(g, 'r2-seed-msg');

  const bobUi = await loginPage(browser, 'bob');
  try {
    // Bob is logged in on main list (NOT opening g). Bob leaves g on another session -> bobUi receives {pres gone} while g is NOT open!
    await bobUi.page.locator(`[data-testid="contact"][data-topic="${g}"]`).waitFor({ state: 'visible', timeout: 8000 });
    assert((await bobProto.leave(g, true)).code < 300, 'bob leave(unsub=true) failed');
    await bobUi.page.waitForTimeout(800);

    // Bob searches for the group tag and opens it from search results to rejoin!
    await bobUi.page.locator('#side-caption-panel a', { hasText: 'chat' }).click();
    const searchInput = bobUi.page.locator('#sidepanel input.search');
    await searchInput.waitFor({ state: 'visible', timeout: 6000 });
    await searchInput.fill(tag);
    await searchInput.press('Enter');
    const searchItem = bobUi.page.locator('#sidepanel ul.contact-box li', { hasText: title }).first();
    await searchItem.waitFor({ state: 'visible', timeout: 8000 });
    await searchItem.click();
    await bobUi.page.waitForSelector(`[data-testid="msg-list"][data-sync-state="idle"]`, { timeout: 10000 });
    await bobUi.page.waitForTimeout(500);

    // Check if input box #send-message-input is visible, enabled, and actually sends!
    const input = bobUi.page.locator('#send-message-input');
    const isVisible = await input.isVisible().catch(() => false);
    const isEnabled = isVisible ? await input.isEnabled().catch(() => false) : false;
    if (!isVisible || !isEnabled) {
      await bobUi.page.screenshot({ path: `${EVIDENCE_DIR}/r2-search-rejoin-disabled.png` });
    }
    assert(isVisible && isEnabled, `R2 reproduced: after rejoining via search, #send-message-input visible=${isVisible} enabled=${isEnabled}`);

    const probeText = 'r2-rejoin-send-' + Date.now();
    await input.fill(probeText);
    await input.press('Enter');
    await bobUi.page.locator('[data-testid="msg"]', { hasText: probeText }).waitFor({ timeout: 6000 });
    return `topic=${g} searchRejoinInputEnabled=true sent=ok`;
  } finally {
    await bobUi.ctx.close();
  }
});

// =========================================================================
// B_R3 (Known open issue R3 from m2-review-3.md): Clicking older pinned message outside initial 100-msg window must jump/show it without error
// =========================================================================
await runCase('B_R3_older_pinned_message_jump', 'R3 回归检查：点击早于当前100条窗口的置顶消息可正常跳转展示', async () => {
  const g = await group(alice, [bobProto], 'M2-R3-' + Date.now().toString().slice(-4));
  cleanupTopics.push({ owner: alice, topic: g });
  await publishBatch(alice, g, 150, 'r3msg', 25);

  // Pin seq=5 (older than latest 100 window 51..150)
  const pinRes = await alice.req('set', { topic: g, aux: { pins: [5] } });
  assert(pinRes.code < 300, `pin seq=5 failed: ${JSON.stringify(pinRes)}`);

  // Mark Bob read=150 so opening g only loads the latest 100 (win.start = 51)
  bobProto.note(g, 'read', 150);
  await until(async () => (await bobProto.req('get', { topic: g, what: 'desc' })).desc?.read === 150, 5000, 'bob read=150');
  await bobProto.leave(g);

  const consoleErrors = [];
  const pageErrors = [];
  const bobUi = await loginPage(browser, 'bob', {
    beforeGoto: p => {
      p.on('pageerror', e => pageErrors.push(e.message));
      p.on('console', m => { if (m.type() === 'error') consoleErrors.push(m.text()); });
    },
  });
  try {
    await bobUi.page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
    await bobUi.page.waitForSelector(`[data-testid="msg-list"][data-synced-to="150"][data-sync-state="idle"]`, { timeout: 10000 });

    const pinnedBar = bobUi.page.locator('#pinned-wrapper .pinned');
    await pinnedBar.waitFor({ state: 'visible', timeout: 8000 });
    await pinnedBar.click();
    await bobUi.page.waitForTimeout(1000);

    const seq5Count = await bobUi.page.locator('[data-testid="msg"][data-seq="5"]').count();
    if (seq5Count !== 1) {
      await bobUi.page.screenshot({ path: `${EVIDENCE_DIR}/r3-older-pin-no-jump.png` });
    }
    assert(seq5Count === 1, `R3 reproduced: clicking older pinned seq=5 did not render/jump to [data-seq="5"] (count=${seq5Count}, consoleErrors=${JSON.stringify(consoleErrors)})`);
    assert(pageErrors.length === 0, `pageErrors on pin click: ${pageErrors.join('; ')}`);
    return `topic=${g} pinnedSeq5Visible=true consoleErrors=${consoleErrors.length}`;
  } finally {
    await bobUi.ctx.close();
  }
});

await browser.close();
for (const { owner, topic } of cleanupTopics) {
  await owner.req('del', { topic, what: 'topic', hard: true }).catch(() => {});
}
alice.close();
bobProto.close();
carol.close();

const summary = { suite: 'm2-browser', base: BASE, project: PROJECT, buildId, results };
if (JSON_OUT) {
  console.log(JSON.stringify(summary, null, 2));
} else {
  const pass = results.filter(r => r.status === 'PASS').length;
  const fail = results.filter(r => r.status === 'FAIL').length;
  console.log(`--- M2 Browser Summary: PASS=${pass} FAIL=${fail} ---`);
}
process.exit(results.some(r => r.status !== 'PASS') ? 1 : 0);
