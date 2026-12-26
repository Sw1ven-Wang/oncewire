// M3 同场景对照脚本：不依赖 M3 新增 data-testid，可直接在原版 (:6070, 0.25.5-upstream) 与改造版 (:6060) 上运行并输出对照指标
// 用法：
//   BASE=http://127.0.0.1:6070 PROJECT=tinode-lab-base node tests/m3-base-compare.mjs
//   BASE=http://127.0.0.1:6060 PROJECT=tinode-lab-mod  node tests/m3-base-compare.mjs
import { mkdirSync } from 'node:fs';
import { chromium } from 'playwright';
import { user, group } from './lib/tn.mjs';

const BASE = process.env.BASE || 'http://127.0.0.1:6070';
const PROJECT = process.env.PROJECT || 'tinode-lab-base';
const EVIDENCE_DIR = process.env.EVIDENCE_DIR || 'reports/evidence/m3';
const TOTAL = Number(process.env.COUNT || 1500);

mkdirSync(EVIDENCE_DIR, { recursive: true });

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

const buildId = await getBuildId();
const alice = await user('alice', BASE);
const bob = await user('bob', BASE);
const carol = await user('carol', BASE);
const gTitle = `M3对照-${Date.now().toString().slice(-4)}`;
const g = await group(alice, [bob, carol], gTitle);
const browser = await chromium.launch({ headless: true });

try {
  await bob.leave(g);
  // Seed TOTAL mixed messages (short + long wrap)
  for (let first = 1; first <= TOTAL; first += 30) {
    await Promise.all(Array.from({ length: 30 }, async (_, i) => {
      const seq = first + i;
      if (seq > TOTAL) return;
      const body = seq % 20 === 1
        ? `row-${seq} ` + '一段用于对比长列表虚拟化与内存占用的长文本消息。'.repeat(24)
        : `row-${seq} 对照消息`;
      await alice.pub(g, body, undefined, 15000);
    }));
  }

  const ctx = await browser.newContext({ locale: 'zh-CN', viewport: { width: 1280, height: 780 } });
  const page = await ctx.newPage();
  page.setDefaultTimeout(12000);
  const externalReqs = [];
  const pageErrors = [];
  page.on('pageerror', e => pageErrors.push(e.message));
  page.on('request', req => {
    const u = req.url();
    if (u.startsWith('http') && !u.startsWith('http://127.0.0.1') && !u.startsWith('http://localhost')) {
      externalReqs.push(u);
    }
  });
  await page.addInitScript(() => {
    window.__tasks = [];
    try {
      new PerformanceObserver(list => window.__tasks.push(...list.getEntries().map(t => t.duration)))
        .observe({ type: 'longtask' });
    } catch {}
  });

  await page.goto(BASE, { waitUntil: 'networkidle' });
  await page.waitForSelector('#inputLogin');
  const loginHeading = await page.locator('#side-caption-panel, .panel-title').first().innerText().catch(() => '');
  const loginBody = await page.evaluate(() => document.body.innerText.slice(0, 220));

  await page.fill('#inputLogin', 'bob');
  await page.fill('input[type="password"]', 'bob123');
  await page.click('button[type="submit"]');
  await page.waitForSelector('#self-avatar', { timeout: 15000 });

  // Open the 3-member group
  const contact = page.locator('#sidepanel ul.contact-box li', { hasText: gTitle }).first();
  await contact.waitFor({ state: 'visible', timeout: 15000 });
  await contact.click();
  await page.locator('#messages-panel').waitFor({ state: 'visible' });
  await page.waitForTimeout(1200);

  const memberCountText = await page.locator('#topic-last-seen').innerText().catch(() => '');
  const dateDividerTexts = await page.evaluate(() =>
    [...document.querySelectorAll('#scroller li.date-line, #scroller .date-bubble, #scroller .date-line')].map(e => e.innerText.trim()).filter(Boolean).slice(0, 5)
  );

  // Load older pages until either we reach TOTAL or hit 65 page fetches (Base fetches 24 per page!)
  const panel = page.locator('#messages-panel');
  let prevCount = 0;
  let stableRounds = 0;
  for (let i = 0; i < 65; i++) {
    const loadBtn = page.locator('[data-testid="load-older"]');
    if (await loadBtn.isVisible().catch(() => false)) {
      await loadBtn.click();
    } else {
      await panel.evaluate(el => { el.scrollTop = 0; });
    }
    await page.waitForTimeout(160);
    const cur = await page.evaluate(() => {
      const scroller = document.querySelector('#scroller');
      const attr = scroller?.getAttribute('data-row-count');
      const domMsgs = document.querySelectorAll('#scroller li.left, #scroller li.right').length;
      return { loaded: attr ? Number(attr) : domMsgs, domMsgs };
    });
    if (cur.loaded >= TOTAL) break;
    if (cur.loaded === prevCount) {
      stableRounds++;
      if (stableRounds >= 5) break;
    } else {
      stableRounds = 0;
    }
    prevCount = cur.loaded;
  }

  // Scroll to middle and check DOM node count, heap, long tasks, and whether new message triggers jump / badge
  await panel.evaluate(el => { el.scrollTop = el.scrollHeight * 0.5; });
  await page.waitForTimeout(400);
  const midScrollBefore = await panel.evaluate(el => ({ top: Math.round(el.scrollTop), sh: el.scrollHeight, ch: el.clientHeight }));
  await alice.pub(g, '对照-阅读中部到达新消息');
  await page.waitForTimeout(800);
  const midScrollAfter = await panel.evaluate(el => ({ top: Math.round(el.scrollTop), sh: el.scrollHeight, ch: el.clientHeight }));
  const newMsgBadge = await page.locator('[data-testid="new-message-count"]').innerText().catch(() => null);
  const jumpedToBottom = (midScrollAfter.sh - midScrollAfter.top - midScrollAfter.ch) < 40;

  const cdp = await ctx.newCDPSession(page);
  await cdp.send('HeapProfiler.collectGarbage');
  const heap = await cdp.send('Runtime.getHeapUsage');
  const domMetrics = await page.evaluate(() => ({
    isVirtual: !!document.querySelector('#scroller.virtual'),
    loadedAttr: document.querySelector('#scroller')?.getAttribute('data-row-count') || null,
    domMsgRows: document.querySelectorAll('#scroller li.left, #scroller li.right').length,
    scrollerNodes: document.querySelectorAll('#scroller *').length,
    longTasks: (window.__tasks || []).length,
    maxTaskMs: Math.round(Math.max(0, ...(window.__tasks || []))),
    totalTaskMs: Math.round((window.__tasks || []).reduce((s, t) => s + t, 0)),
  }));
  domMetrics.heapMiB = Math.ceil(heap.usedSize / 1048576);

  // Check narrow 360x640 layout overflow
  await page.setViewportSize({ width: 360, height: 640 });
  await page.waitForTimeout(300);
  const narrow360 = await page.evaluate(() => {
    const input = document.querySelector('#send-message-input');
    const r = input ? input.getBoundingClientRect() : null;
    return {
      overflow: document.documentElement.scrollWidth - window.innerWidth,
      inputInside: r ? (r.left >= 0 && r.right <= window.innerWidth + 1 && r.bottom <= window.innerHeight + 1) : false,
    };
  });

  if (PROJECT === 'tinode-lab-base') {
    await page.setViewportSize({ width: 1280, height: 780 });
    await page.waitForTimeout(200);
    await page.screenshot({ path: `${EVIDENCE_DIR}/base-compare-desktop.png`, animations: 'disabled' });
  }

  const report = {
    project: PROJECT,
    base: BASE,
    buildId,
    seededMessages: TOTAL,
    loginHeading: loginHeading.trim(),
    hasChineseLogin: loginBody.includes('登录'),
    externalCdnRequests: externalReqs.length,
    memberCountText: memberCountText.trim(),
    dateDividerTexts,
    domMetrics,
    midArrival: { jumpedToBottom, newMsgBadge },
    narrow360,
    pageErrors,
  };
  console.log(JSON.stringify(report, null, 2));
  await ctx.close();
} finally {
  await browser.close();
  await alice.req('del', { topic: g, what: 'topic', hard: true }).catch(() => {});
  alice.close();
  bob.close();
  carol.close();
}
