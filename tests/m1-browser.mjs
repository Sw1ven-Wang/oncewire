// M1 浏览器端独立验收套件（Playwright 无界面，单浏览器多独立上下文）
// 运行：BASE=http://127.0.0.1:6060 node tests/m1-browser.mjs
import { mkdirSync } from 'node:fs';
import { chromium } from 'playwright';

const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const EVIDENCE_DIR = process.env.EVIDENCE_DIR || 'reports/evidence/m1';
const JSON_OUT = process.argv.includes('--json');

mkdirSync(EVIDENCE_DIR, { recursive: true });

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

const results = [];
async function runCase(id, name, fn, { pendingRework = false } = {}) {
  const t0 = performance.now();
  try {
    const detail = await fn();
    const ms = Math.round(performance.now() - t0);
    results.push({ id, name, status: 'PASS', ms, detail: detail || '' });
    if (!JSON_OUT) console.log(`[PASS] ${id} ${name} (${ms}ms) ${detail || ''}`);
  } catch (err) {
    const ms = Math.round(performance.now() - t0);
    const status = pendingRework ? 'PENDING_REWORK' : 'FAIL';
    results.push({ id, name, status, ms, error: err.message });
    if (!JSON_OUT) {
      const label = pendingRework ? '待后端返工' : 'FAIL';
      console.log(`[${label}] ${id} ${name} (${ms}ms): ${err.message}`);
    }
  }
}

async function login(page, username, password = `${username}123`) {
  await page.goto(BASE, { waitUntil: 'networkidle' });
  await page.waitForSelector('#inputLogin', { timeout: 10000 });
  await page.fill('#inputLogin', username);
  await page.fill('input[type="password"]', password);
  // Keep login unchecked or checked? For refresh recovery we need session to survive reload,
  // Tinode keeps session in sessionStorage/localStorage when "保持登录" is checked.
  const keepLogin = page.locator('#save-token');
  if (await keepLogin.count()) {
    const iconText = (await keepLogin.innerText()).trim();
    if (iconText === 'check_box_outline_blank') {
      await keepLogin.click();
    }
  }
  await page.click('button[type="submit"]');
  await page.waitForSelector('#self-avatar', { timeout: 12000 });
  await page.waitForTimeout(400);
}

async function logout(page) {
  await page.locator('#side-caption-panel a', { hasText: 'settings' }).click();
  await page.locator('#sidepanel a.flat-button', { hasText: 'security' }).click();
  await page.locator('#sidepanel a.flat-button', { hasText: 'exit_to_app' }).click();
  await page.waitForSelector('#inputLogin', { timeout: 10000 });
}

async function openTopicByTitle(page, title) {
  const item = page.locator('#sidepanel ul.contact-box li', { hasText: title }).first();
  await item.waitFor({ state: 'visible', timeout: 12000 });
  await item.click();
  await page.waitForSelector('#send-message-input', { timeout: 10000 });
  await page.waitForTimeout(300);
}

async function sendText(page, text) {
  const input = page.locator('#send-message-input');
  await input.waitFor({ state: 'visible', timeout: 10000 });
  await input.fill(text);
  await input.press('Enter');
}

const buildId = await getBuildId();
if (!JSON_OUT) {
  console.log(`=== M1 Browser Acceptance | BASE=${BASE} BUILD=${buildId} ===`);
}

const browser = await chromium.launch({ headless: true });

// Shared state across ordered scenarios on 3 isolated contexts of 1 browser
const aliceCtx = await browser.newContext({ viewport: { width: 1280, height: 800 } });
const bobCtx = await browser.newContext({ viewport: { width: 1280, height: 800 } });
const carolCtx = await browser.newContext({ viewport: { width: 1280, height: 800 } });

const alicePage = await aliceCtx.newPage();
const bobPage = await bobCtx.newPage();
const carolPage = await carolCtx.newPage();

// Attach controllable WebSocket route on Alice BEFORE navigating so all WS traffic is observable/controllable
const wsControl = {
  dropAckForText: null,       // string substring in pub.content -> drop server 202 ctrl
  dropAckOnlyOnce: false,     // if true, drop only the very first 202 ctrl for that text
  stripSeqForText: null,      // string substring -> strip params.seq from server 202 ctrl
  blockPubForText: null,      // string substring -> drop outgoing {pub} completely (never reaches server)
  droppedAcks: [],
  retryAcks: [],
  capturedPubs: [],
  trackedPubIds: new Map(),   // reqId -> { text, cmid, mode }
  dropDataCmids: new Set(),   // cmids whose server {data} echo should also be dropped while active
  stripDataCmids: new Set(),  // cmids whose server {data} echo should be dropped during stripSeq
};

await alicePage.routeWebSocket(/\/v0\/channels/, ws => {
  const server = ws.connectToServer();
  ws.onMessage(raw => {
    if (typeof raw === 'string') {
      try {
        const msg = JSON.parse(raw);
        if (msg.pub) {
          const contentStr = typeof msg.pub.content === 'string'
            ? msg.pub.content
            : JSON.stringify(msg.pub.content || '');
          const cmidVal = msg.pub.head?.['x-im-cmid'] || null;
          wsControl.capturedPubs.push({ id: msg.pub.id, topic: msg.pub.topic, content: contentStr, cmid: cmidVal });

          if (wsControl.blockPubForText && contentStr.includes(wsControl.blockPubForText)) {
            // Silently drop outgoing pub to simulate offline/lost packet before server
            return;
          }
          if (wsControl.dropAckForText && contentStr.includes(wsControl.dropAckForText)) {
            wsControl.trackedPubIds.set(msg.pub.id, { text: contentStr, cmid: cmidVal, mode: 'dropAck' });
            if (cmidVal) wsControl.dropDataCmids.add(cmidVal);
          } else if (wsControl.stripSeqForText && contentStr.includes(wsControl.stripSeqForText)) {
            wsControl.trackedPubIds.set(msg.pub.id, { text: contentStr, cmid: cmidVal, mode: 'stripSeq' });
            if (cmidVal) wsControl.stripDataCmids.add(cmidVal);
          }
        }
      } catch {}
    }
    server.send(raw);
  });

  server.onMessage(raw => {
    if (typeof raw === 'string') {
      try {
        const msg = JSON.parse(raw);
        if (msg.data && msg.data.head?.['x-im-cmid']) {
          const c = msg.data.head['x-im-cmid'];
          if (wsControl.dropAckForText && wsControl.dropDataCmids.has(c)) {
            return; // Drop server {data} echo alongside dropped {ctrl} ack
          }
          if (wsControl.stripSeqForText && wsControl.stripDataCmids.has(c)) {
            return; // Real cluster unloaded 202-without-seq has no {data} broadcast yet
          }
        }
        if (msg.ctrl && msg.ctrl.id && wsControl.trackedPubIds.has(msg.ctrl.id)) {
          const info = wsControl.trackedPubIds.get(msg.ctrl.id);
          if (info.mode === 'dropAck' && wsControl.dropAckForText && msg.ctrl.code === 202) {
            if (!wsControl.dropAckOnlyOnce || wsControl.droppedAcks.length === 0) {
              wsControl.droppedAcks.push({ ctrl: msg.ctrl, cmid: info.cmid });
              // Drop this server confirmation!
              return;
            }
          }
          if (info.mode === 'stripSeq' && wsControl.stripSeqForText && msg.ctrl.code === 202) {
            const mutated = {
              ...msg,
              ctrl: {
                ...msg.ctrl,
                params: msg.ctrl.params ? Object.fromEntries(Object.entries(msg.ctrl.params).filter(([k]) => k !== 'seq')) : undefined,
              },
            };
            ws.send(JSON.stringify(mutated));
            return;
          }
        }
        if (msg.ctrl && msg.ctrl.code === 202 && msg.ctrl.params?.dup) {
          wsControl.retryAcks.push(msg.ctrl);
        }
      } catch {}
    }
    ws.send(raw);
  });
});

let groupTitle = '';
let groupUrl = '';

// B1 / T01: 3-account login, version badge, create group, group chat, P2P chat
await runCase('B1_T01_login_group_p2p', 'T01 三账号登录、改造版标识、建群与私聊', async () => {
  // Check login page version & Chinese UI
  await alicePage.goto(BASE, { waitUntil: 'networkidle' });
  await alicePage.waitForSelector('#inputLogin', { timeout: 10000 });
  const loginText = await alicePage.evaluate(() => document.body.innerText);
  assert(loginText.includes('改造版'), `login page missing "改造版": ${loginText.slice(0, 200)}`);
  assert(buildId === 'unknown' || loginText.includes(buildId), `login page missing buildId "${buildId}"`);
  assert(loginText.includes('登录'), `expected Chinese UI by default, got: ${loginText.slice(0, 120)}`);

  // Login Alice, Bob, Carol in 3 isolated contexts
  await Promise.all([
    (async () => {
      await alicePage.fill('#inputLogin', 'alice');
      await alicePage.fill('input[type="password"]', 'alice123');
      const keep = alicePage.locator('#save-token');
      if (await keep.count() && (await keep.innerText()).trim() === 'check_box_outline_blank') {
        await keep.click();
      }
      await alicePage.click('button[type="submit"]');
      await alicePage.waitForSelector('#self-avatar', { timeout: 12000 });
    })(),
    login(bobPage, 'bob'),
    login(carolPage, 'carol'),
  ]);

  // Verify Settings -> Support ("About") displays "改造版" and buildId
  await alicePage.locator('#side-caption-panel a', { hasText: 'settings' }).click();
  await alicePage.locator('#sidepanel a.flat-button', { hasText: 'contact_support' }).click();
  await alicePage.waitForTimeout(300);
  const aboutText = await alicePage.locator('#sidepanel').innerText();
  assert(aboutText.includes('改造版') && (buildId === 'unknown' || aboutText.includes(buildId)),
    `Settings About missing version badge: ${aboutText}`);
  // Return to chats list
  await alicePage.locator('#sidepanel #side-caption-panel a', { hasText: 'arrow_back' }).click();
  await alicePage.locator('#sidepanel #side-caption-panel a', { hasText: 'arrow_back' }).click();

  // Alice creates a new group via UI
  groupTitle = `QA群-${Date.now().toString().slice(-5)}`;
  await alicePage.locator('#side-caption-panel a', { hasText: 'chat' }).click();
  await alicePage.locator('#sidepanel ul.tabbar li').nth(1).click();
  await alicePage.fill('#new-topic-fn', groupTitle);
  await alicePage.locator('#sidepanel button', { hasText: '创建' }).click();
  await alicePage.waitForURL(/#\/grp/, { timeout: 10000 });
  groupUrl = alicePage.url();

  // Invite Bob & Carol via UI
  await alicePage.locator('#topic-caption-panel a', { hasText: 'more_vert' }).click();
  await alicePage.locator('ul.menu li').first().click();
  await alicePage.locator('#info-view a, #info-view button').filter({ hasText: 'person_add' }).first().click();
  await alicePage.locator('#info-view li', { hasText: 'Bob Smith' }).first().click();
  await alicePage.locator('#info-view li', { hasText: 'Carol Xmas' }).first().click();
  await alicePage.locator('#info-view button.primary').click();
  await alicePage.waitForTimeout(500);
  await alicePage.locator('#info-view a', { hasText: 'close' }).first().click();

  // Bob & Carol open the new group
  await Promise.all([
    openTopicByTitle(bobPage, groupTitle),
    openTopicByTitle(carolPage, groupTitle),
  ]);

  // Exchange group messages
  const gMsgAlice = `群消息-Alice-${Date.now().toString().slice(-4)}`;
  const gMsgBob = `群消息-Bob-${Date.now().toString().slice(-4)}`;
  const gMsgCarol = `群消息-Carol-${Date.now().toString().slice(-4)}`;

  await sendText(alicePage, gMsgAlice);
  await bobPage.locator('[data-testid="msg"]', { hasText: gMsgAlice }).waitFor({ timeout: 8000 });
  await carolPage.locator('[data-testid="msg"]', { hasText: gMsgAlice }).waitFor({ timeout: 8000 });

  await sendText(bobPage, gMsgBob);
  await alicePage.locator('[data-testid="msg"]', { hasText: gMsgBob }).waitFor({ timeout: 8000 });

  await sendText(carolPage, gMsgCarol);
  await alicePage.locator('[data-testid="msg"]', { hasText: gMsgCarol }).waitFor({ timeout: 8000 });

  await alicePage.screenshot({ path: `${EVIDENCE_DIR}/mod-group-chat.png` });

  // P2P chat between Alice and Bob
  await openTopicByTitle(alicePage, 'Bob Smith');
  await openTopicByTitle(bobPage, 'Alice Hatter');
  const p2pMsg = `私聊测试-${Date.now().toString().slice(-4)}`;
  await sendText(alicePage, p2pMsg);
  await bobPage.locator('[data-testid="msg"]', { hasText: p2pMsg }).waitFor({ timeout: 8000 });
  const p2pReply = `私聊回复-${Date.now().toString().slice(-4)}`;
  await sendText(bobPage, p2pReply);
  await alicePage.locator('[data-testid="msg"]', { hasText: p2pReply }).waitFor({ timeout: 8000 });

  // Switch Alice & Bob back to group for subsequent tests
  await Promise.all([
    openTopicByTitle(alicePage, groupTitle),
    openTopicByTitle(bobPage, groupTitle),
  ]);

  return `group=${groupTitle} build=${buildId} 3-user group+p2p verified`;
});

// B2 / T02: Drop first ack via WebSocket route -> unconfirmed -> click msg-retry -> single bubble on both sides
await runCase('B2_T02_drop_ack_retry_single_bubble', 'T02 丢弃一次确认→unconfirmed→点击 msg-retry→双方单气泡', async () => {
  const msgText = `T02丢确认测试-${Date.now().toString().slice(-5)}`;
  wsControl.droppedAcks = [];
  wsControl.retryAcks = [];
  wsControl.dropAckForText = msgText;
  wsControl.dropAckOnlyOnce = false; // keep dropping auto-retry acks until we capture unconfirmed & click msg-retry

  await sendText(alicePage, msgText);

  // Verify Bob already received it (proving server committed!)
  await bobPage.locator('[data-testid="msg"]', { hasText: msgText }).waitFor({ timeout: 8000 });

  // Wait for Alice's message status to transition to unconfirmed (default timeout is 8s)
  const aliceBubble = alicePage.locator('[data-testid="msg"]', { hasText: msgText });
  await aliceBubble.waitFor({ timeout: 5000 });
  const statusEl = aliceBubble.locator('[data-testid="msg-status"]');
  await statusEl.waitFor({ timeout: 5000 });

  // Poll up to 15s for data-status="unconfirmed" and msg-retry button visible
  await alicePage.waitForFunction(
    (text) => {
      const msgs = [...document.querySelectorAll('[data-testid="msg"]')].filter(el => el.innerText.includes(text));
      if (msgs.length === 0) return false;
      const st = msgs[0].querySelector('[data-testid="msg-status"]');
      const retry = msgs[0].querySelector('[data-testid="msg-retry"]');
      return st?.getAttribute('data-status') === 'unconfirmed' && !!retry;
    },
    msgText,
    { timeout: 15000 }
  );

  const cmidAttr = await aliceBubble.first().getAttribute('data-cmid');
  assert(cmidAttr && cmidAttr.length >= 16, `expected valid data-cmid on bubble, got: ${cmidAttr}`);
  assert(wsControl.droppedAcks.length >= 1, `expected at least 1 dropped server 202 ack, got ${wsControl.droppedAcks.length}`);

  await alicePage.screenshot({ path: `${EVIDENCE_DIR}/mod-unconfirmed.png` });

  // Stop dropping acks, then click msg-retry
  wsControl.dropAckForText = null;
  const retryBtn = aliceBubble.first().locator('[data-testid="msg-retry"]');
  await retryBtn.click();

  // Wait for status to leave unconfirmed/sending and become accepted/received/read
  await alicePage.waitForFunction(
    (text) => {
      const msgs = [...document.querySelectorAll('[data-testid="msg"]')].filter(el => el.innerText.includes(text));
      if (msgs.length !== 1) return false;
      const st = msgs[0].querySelector('[data-testid="msg-status"]')?.getAttribute('data-status');
      return st === 'accepted' || st === 'received' || st === 'read';
    },
    msgText,
    { timeout: 12000 }
  );

  await alicePage.waitForTimeout(500);
  const aliceCount = await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).count();
  const bobCount = await bobPage.locator('[data-testid="msg"]', { hasText: msgText }).count();
  const finalStatus = await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).first().locator('[data-testid="msg-status"]').getAttribute('data-status');
  const finalSeq = await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).first().getAttribute('data-seq');

  await alicePage.screenshot({ path: `${EVIDENCE_DIR}/mod-alice-after-retry.png` });
  await bobPage.screenshot({ path: `${EVIDENCE_DIR}/mod-bob-after-retry.png` });

  assert(aliceCount === 1, `Alice expected 1 bubble, got ${aliceCount}`);
  assert(bobCount === 1, `Bob expected 1 bubble, got ${bobCount}`);
  assert(wsControl.retryAcks.some(c => c.params?.dup === true), `expected server retry ack with dup:true, got ${JSON.stringify(wsControl.retryAcks)}`);

  return `cmid=${cmidAttr} seq=${finalSeq} droppedAcks=${wsControl.droppedAcks.length} finalStatus=${finalStatus} aliceBubbles=1 bobBubbles=1`;
});

// B3: r2 client classification — 202 without params.seq must be treated as unconfirmed
await runCase('B3_r2_202_noseq_unconfirmed', 'r2 无 params.seq 的 202 判为待确认，重试后单气泡', async () => {
  const msgText = `R2无seq202-${Date.now().toString().slice(-5)}`;
  wsControl.stripSeqForText = msgText;

  await sendText(alicePage, msgText);
  await alicePage.waitForFunction(
    (text) => {
      const msgs = [...document.querySelectorAll('[data-testid="msg"]')].filter(el => el.innerText.includes(text));
      if (msgs.length === 0) return false;
      const st = msgs[0].querySelector('[data-testid="msg-status"]')?.getAttribute('data-status');
      return st === 'unconfirmed';
    },
    msgText,
    { timeout: 12000 }
  );

  wsControl.stripSeqForText = null;
  const retryBtn = alicePage.locator('[data-testid="msg"]', { hasText: msgText }).first().locator('[data-testid="msg-retry"]');
  if (await retryBtn.isVisible().catch(() => false)) {
    await retryBtn.click();
  }

  await alicePage.waitForFunction(
    (text) => {
      const msgs = [...document.querySelectorAll('[data-testid="msg"]')].filter(el => el.innerText.includes(text));
      if (msgs.length !== 1) return false;
      const st = msgs[0].querySelector('[data-testid="msg-status"]')?.getAttribute('data-status');
      return st === 'accepted' || st === 'received' || st === 'read';
    },
    msgText,
    { timeout: 12000 }
  );

  const aliceCount = await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).count();
  const bobCount = await bobPage.locator('[data-testid="msg"]', { hasText: msgText }).count();
  assert(aliceCount === 1 && bobCount === 1, `expected 1 bubble on each side, got alice=${aliceCount} bob=${bobCount}`);

  return `202-without-seq->unconfirmed->retry->confirmed alice=1 bob=1`;
});

// B4: Refresh recovery (IndexedDB outbox persists unconfirmed draft across reload)
await runCase('B4_refresh_recovery', '刷新恢复：未送达草稿刷新后恢复并可重试送达', async () => {
  const msgText = `刷新恢复草稿-${Date.now().toString().slice(-5)}`;
  wsControl.blockPubForText = msgText; // Never reaches server before reload

  await sendText(alicePage, msgText);
  // Wait for bubble to appear locally in Alice's UI
  await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).waitFor({ timeout: 5000 });
  // Ensure Bob has NOT received it
  await alicePage.waitForTimeout(500);
  const bobBeforeReload = await bobPage.locator('[data-testid="msg"]', { hasText: msgText }).count();
  assert(bobBeforeReload === 0, `expected Bob not to receive blocked msg before reload, got ${bobBeforeReload}`);

  // Reload Alice's page while STILL blocking outgoing pub for msgText
  await alicePage.reload({ waitUntil: 'networkidle' });
  await alicePage.waitForSelector('#self-avatar', { timeout: 12000 });
  // Open group if not automatically active
  if (!alicePage.url().includes('#/grp')) {
    await openTopicByTitle(alicePage, groupTitle);
  } else {
    await alicePage.waitForSelector('#send-message-input', { timeout: 10000 });
  }

  // Verify the pending message is recovered from IndexedDB outbox!
  await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).waitFor({ timeout: 10000 });
  const recoveredStatus = await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).first()
    .locator('[data-testid="msg-status"]').getAttribute('data-status');
  assert(
    recoveredStatus === 'sending' || recoveredStatus === 'unconfirmed',
    `expected recovered status sending/unconfirmed, got ${recoveredStatus}`
  );

  // Now unblock WS and wait/click retry so it delivers
  wsControl.blockPubForText = null;
  await alicePage.waitForFunction(
    (text) => {
      const msgs = [...document.querySelectorAll('[data-testid="msg"]')].filter(el => el.innerText.includes(text));
      if (msgs.length === 0) return false;
      const st = msgs[0].querySelector('[data-testid="msg-status"]')?.getAttribute('data-status');
      const retry = msgs[0].querySelector('[data-testid="msg-retry"]');
      if (st === 'accepted' || st === 'received' || st === 'read') return true;
      if (st === 'unconfirmed' && retry) { retry.click(); return false; }
      return false;
    },
    msgText,
    { timeout: 16000 }
  );

  await bobPage.locator('[data-testid="msg"]', { hasText: msgText }).waitFor({ timeout: 8000 });
  await alicePage.waitForTimeout(300);
  const aliceCount = await alicePage.locator('[data-testid="msg"]', { hasText: msgText }).count();
  const bobCount = await bobPage.locator('[data-testid="msg"]', { hasText: msgText }).count();
  assert(aliceCount === 1 && bobCount === 1, `expected 1 bubble each after recovery, got alice=${aliceCount} bob=${bobCount}`);
  await alicePage.screenshot({ path: `${EVIDENCE_DIR}/mod-refresh-recovery.png` });

  return `recoveredStatus=${recoveredStatus} -> delivered alice=1 bob=1`;
});

// B5 / T05: Logout & switch account does NOT leak previous user's unconfirmed drafts
await runCase('B5_T05_logout_switch_account', 'T05 退出换账号不见他人待发草稿', async () => {
  const secretDraft = `Alice私密草稿-${Date.now().toString().slice(-5)}`;
  wsControl.blockPubForText = secretDraft;

  await sendText(alicePage, secretDraft);
  await alicePage.locator('[data-testid="msg"]', { hasText: secretDraft }).waitFor({ timeout: 5000 });

  // Logout Alice
  await logout(alicePage);

  // Allow all WS traffic now, then log in as Carol on the SAME browser context (shared IndexedDB/localStorage)
  wsControl.blockPubForText = null;
  const pubsBeforeCarol = wsControl.capturedPubs.length;

  await alicePage.fill('#inputLogin', 'carol');
  await alicePage.fill('input[type="password"]', 'carol123');
  await alicePage.click('button[type="submit"]');
  await alicePage.waitForSelector('#self-avatar', { timeout: 12000 });

  await openTopicByTitle(alicePage, groupTitle);
  await alicePage.waitForTimeout(1500);

  const pageText = await alicePage.evaluate(() => document.body.innerText);
  const inputVal = await alicePage.locator('#send-message-input').inputValue();
  const leakedPubs = wsControl.capturedPubs.slice(pubsBeforeCarol).filter(p => p.content.includes(secretDraft));

  await alicePage.screenshot({ path: `${EVIDENCE_DIR}/mod-account-isolation.png` });

  assert(!pageText.includes(secretDraft), `Carol saw Alice's draft in DOM!`);
  assert(!inputVal.includes(secretDraft), `Carol saw Alice's draft in input box!`);
  assert(leakedPubs.length === 0, `Carol auto-sent Alice's draft: ${JSON.stringify(leakedPubs)}`);

  // Switch back to Alice on the SAME browser context -> verify Alice recovers her own draft!
  wsControl.blockPubForText = secretDraft;
  await logout(alicePage);
  await alicePage.fill('#inputLogin', 'alice');
  await alicePage.fill('input[type="password"]', 'alice123');
  await alicePage.click('button[type="submit"]');
  await alicePage.waitForSelector('#self-avatar', { timeout: 12000 });
  await openTopicByTitle(alicePage, groupTitle);
  await alicePage.locator('[data-testid="msg"]', { hasText: secretDraft }).waitFor({ timeout: 8000 });
  wsControl.blockPubForText = null;

  return `carolSeesAliceDraft=false leakedPubs=0 aliceSwitchBackRecovered=true`;
});

// B6: Offline external network (block all non-localhost requests) -> page still loads cleanly
await runCase('B6_offline_external_network', '断外网仍可正常加载页面且无外部依赖', async () => {
  const extCtx = await browser.newContext({ viewport: { width: 1280, height: 800 } });
  const extPage = await extCtx.newPage();
  const blockedExternal = [];
  const failedLocal = [];
  const pageErrors = [];

  extPage.on('pageerror', err => pageErrors.push(err.message));
  extPage.on('requestfailed', req => {
    const u = new URL(req.url());
    if (u.hostname === '127.0.0.1' || u.hostname === 'localhost') {
      failedLocal.push(`${req.url()} (${req.failure()?.errorText})`);
    }
  });

  await extCtx.route('**/*', route => {
    const url = route.request().url();
    if (url.startsWith('data:') || url.startsWith('blob:')) {
      return route.continue();
    }
    const u = new URL(url);
    if (u.hostname !== '127.0.0.1' && u.hostname !== 'localhost') {
      blockedExternal.push(url);
      return route.abort('internetdisconnected');
    }
    return route.continue();
  });

  await extPage.goto(BASE, { waitUntil: 'networkidle' });
  await extPage.waitForSelector('#inputLogin', { timeout: 10000 });
  const bodyText = await extPage.evaluate(() => document.body.innerText);
  const fontsLoaded = await extPage.evaluate(async () => {
    await document.fonts.ready;
    return [...document.fonts].filter(f => f.status === 'loaded').map(f => f.family);
  });

  await extPage.screenshot({ path: `${EVIDENCE_DIR}/mod-offline-ext.png` });
  await extCtx.close();

  assert(blockedExternal.length === 0, `page attempted external network requests: ${blockedExternal.join(', ')}`);
  assert(pageErrors.length === 0, `pageerror during offline load: ${pageErrors.join('; ')}`);
  assert(failedLocal.length === 0, `local resources failed: ${failedLocal.join('; ')}`);
  assert(bodyText.includes('登录') && bodyText.includes('改造版'), `login page incomplete offline`);

  return `externalRequests=0 pageErrors=0 loadedFonts=${[...new Set(fontsLoaded)].join(',') || 'system'}`;
});

await browser.close();

const summary = {
  suite: 'm1-browser',
  base: BASE,
  buildId,
  results,
};

if (JSON_OUT) {
  console.log(JSON.stringify(summary, null, 2));
} else {
  const pass = results.filter(r => r.status === 'PASS').length;
  const fail = results.filter(r => r.status === 'FAIL').length;
  const pending = results.filter(r => r.status === 'PENDING_REWORK').length;
  console.log(`--- Browser Summary: PASS=${pass} FAIL=${fail} 待后端返工=${pending} ---`);
}

process.exit(results.some(r => r.status !== 'PASS') ? 1 : 0);
