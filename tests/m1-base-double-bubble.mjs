// M1 原版对照：在原版 v0.25.5 (:6070) 上复现“服务端已提交、确认丢失、重连重发导致双气泡”并保存截图证据
// 运行：PROJECT=tinode-lab-base BASE=http://127.0.0.1:6070 node tests/m1-base-double-bubble.mjs
import { mkdirSync } from 'node:fs';
import { chromium } from 'playwright';
import { user, group, sql } from './lib/tn.mjs';

const BASE = process.env.BASE || 'http://127.0.0.1:6070';
const PROJECT = process.env.PROJECT || 'tinode-lab-base';
const EVIDENCE_DIR = process.env.EVIDENCE_DIR || 'reports/evidence/m1';

mkdirSync(EVIDENCE_DIR, { recursive: true });

// Create a fresh group via protocol so Alice & Bob share a clean room
const aProto = await user('alice', BASE);
const bProto = await user('bob', BASE);
const groupTitle = `Base双气泡-${Date.now().toString().slice(-4)}`;
const topic = await group(aProto, [bProto], groupTitle);
aProto.close();
bProto.close();

const browser = await chromium.launch({ headless: true });
const aliceCtx = await browser.newContext({ viewport: { width: 1280, height: 800 } });
const bobCtx = await browser.newContext({ viewport: { width: 1280, height: 800 } });
const alicePage = await aliceCtx.newPage();
const bobPage = await bobCtx.newPage();

const targetText = `原版丢确认重发-${Date.now().toString().slice(-4)}`;
let droppedFirst = false;
let firstPubId = null;

await alicePage.routeWebSocket(/\/v0\/channels/, ws => {
  const server = ws.connectToServer();
  ws.onMessage(raw => {
    if (typeof raw === 'string') {
      try {
        const m = JSON.parse(raw);
        if (m.pub && !droppedFirst && String(m.pub.content || '').includes(targetText)) {
          firstPubId = m.pub.id;
        }
      } catch {}
    }
    server.send(raw);
  });
  server.onMessage(raw => {
    if (typeof raw === 'string' && !droppedFirst && firstPubId) {
      try {
        const m = JSON.parse(raw);
        if (m.ctrl && m.ctrl.id === firstPubId && m.ctrl.code === 202) {
          droppedFirst = true;
          // Server already committed! Drop ack and drop client socket to trigger SDK reconnect + resend.
          ws.close();
          return;
        }
        if (m.data && String(m.data.content || '').includes(targetText)) {
          return;
        }
      } catch {}
    }
    ws.send(raw);
  });
});

async function loginBase(page, u) {
  await page.goto(BASE, { waitUntil: 'networkidle' });
  await page.waitForSelector('#inputLogin', { timeout: 15000 });
  await page.fill('#inputLogin', u);
  await page.fill('input[type="password"]', u + '123');
  await page.click('button[type="submit"]');
  await page.waitForSelector('#self-avatar', { timeout: 15000 });
  const item = page.locator('#sidepanel ul.contact-box li', { hasText: groupTitle }).first();
  await item.waitFor({ state: 'visible', timeout: 15000 });
  await item.click();
  await page.waitForSelector('#send-message-input', { timeout: 10000 });
  await page.waitForTimeout(400);
}

await Promise.all([loginBase(alicePage, 'alice'), loginBase(bobPage, 'bob')]);

// Alice sends message; server commits seq=1, ack is dropped & socket closed, SDK reconnects and resends seq=2
await alicePage.fill('#send-message-input', targetText);
await alicePage.locator('#send-message-input').press('Enter');

// Wait for Bob to receive 2 bubbles with targetText
await bobPage.waitForFunction(
  (txt) => [...document.querySelectorAll('#messages-container li .message-content')].filter(e => e.innerText.includes(txt)).length >= 2,
  targetText,
  { timeout: 25000 }
);
await alicePage.waitForTimeout(1500);

const aliceBubbles = await alicePage.evaluate(
  (txt) => [...document.querySelectorAll('#messages-container li .message-content')].filter(e => e.innerText.includes(txt)).length,
  targetText
);
const bobBubbles = await bobPage.evaluate(
  (txt) => [...document.querySelectorAll('#messages-container li .message-content')].filter(e => e.innerText.includes(txt)).length,
  targetText
);
const dbRow = sql(`SELECT CONCAT((SELECT COUNT(*) FROM messages WHERE topic='${topic}'),'/',(SELECT seqid FROM topics WHERE name='${topic}'))`, PROJECT);

await alicePage.screenshot({ path: `${EVIDENCE_DIR}/base-double-bubble-alice.png` });
await bobPage.screenshot({ path: `${EVIDENCE_DIR}/base-double-bubble-bob.png` });
await browser.close();

console.log(`BASE DOUBLE-BUBBLE REPRODUCED: topic=${topic} text="${targetText}" aliceBubbles=${aliceBubbles} bobBubbles=${bobBubbles} dbRows/seq=${dbRow}`);
if (bobBubbles < 2 || aliceBubbles < 2) {
  console.error(`Expected double bubbles (>=2) on Base, got alice=${aliceBubbles} bob=${bobBubbles}`);
  process.exit(1);
}
process.exit(0);
