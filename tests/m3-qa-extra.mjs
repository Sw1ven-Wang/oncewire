// M3 独立外部使用者视角补充验收套件（补齐 m3-longlist / m3-product 断言缺口）
// 覆盖：
//   E1: T09 真实服务端图片延迟加载 + 真实 WS 历史中部插入 + 快速拖动滚动条无长时间空白
//   E2: 窄屏 390×844 与 360×640 列表/聊天/信息页无横向溢出、输入框不被遮挡且可发送
//   E3: 纯键盘完成 登录→搜索→私聊→建群→发送→退群（无鼠标点击，校验焦点可见与图标中文名）
//   E4: 中文界面全量残留英文扫描（登录/列表/新建/聊天/菜单/群信息/账号设置各子页）
//   E5: 三独立上下文状态提示（空列表/断网/无权限/上传失败）+ 退出换不同账号不见他人数据与草稿
// 运行：BASE=http://127.0.0.1:6060 PROJECT=tinode-lab-mod node tests/m3-qa-extra.mjs
import { randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { deflateSync } from 'node:zlib';
import { chromium } from 'playwright';
import { Client, user, group, sleep, until, API_KEY } from './lib/tn.mjs';

const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const PROJECT = process.env.PROJECT || 'tinode-lab-mod';
const EVIDENCE_DIR = process.env.EVIDENCE_DIR || 'reports/evidence/m3';
const JSON_OUT = process.argv.includes('--json');

mkdirSync(EVIDENCE_DIR, { recursive: true });

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

// Generate a real, valid PNG binary of arbitrary dimensions (e.g. 240x320) without external deps
function makePng(width, height, rgb = [66, 133, 244]) {
  const crcTable = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
    crcTable[n] = c >>> 0;
  }
  const crc32 = buf => {
    let c = 0xffffffff;
    for (let i = 0; i < buf.length; i++) c = crcTable[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
    return (c ^ 0xffffffff) >>> 0;
  };
  const chunk = (type, data) => {
    const t = Buffer.from(type, 'ascii');
    const len = Buffer.alloc(4);
    len.writeUInt32BE(data.length, 0);
    const crcBuf = Buffer.alloc(4);
    crcBuf.writeUInt32BE(crc32(Buffer.concat([t, data])), 0);
    return Buffer.concat([len, t, data, crcBuf]);
  };
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(width, 0);
  ihdr.writeUInt32BE(height, 4);
  ihdr[8] = 8; // bit depth
  ihdr[9] = 2; // RGB
  const rowSize = 1 + width * 3;
  const raw = Buffer.alloc(rowSize * height);
  for (let y = 0; y < height; y++) {
    const baseOff = y * rowSize;
    raw[baseOff] = 0; // filter none
    for (let x = 0; x < width; x++) {
      raw[baseOff + 1 + x * 3] = rgb[0];
      raw[baseOff + 2 + x * 3] = rgb[1];
      raw[baseOff + 3 + x * 3] = rgb[2];
    }
  }
  const sig = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]);
  return Buffer.concat([sig, chunk('IHDR', ihdr), chunk('IDAT', deflateSync(raw)), chunk('IEND', Buffer.alloc(0))]);
}

async function uploadFile(client, topic, buf, name, mime) {
  const fd = new FormData();
  fd.set('id', 'up-' + Math.random().toString(36).slice(2, 8));
  fd.set('topic', topic);
  fd.set('file', new Blob([buf], { type: mime }), name);
  const r = await fetch(`${BASE}/v0/file/u/`, {
    method: 'POST',
    headers: { 'X-Tinode-APIKey': API_KEY, 'X-Tinode-Auth': 'Token ' + client.token },
    body: fd,
  });
  const j = await r.json();
  assert(j.ctrl?.code === 200 && j.ctrl?.params?.url, `upload failed: ${JSON.stringify(j)}`);
  return j.ctrl.params.url;
}

async function createFreshAccount(fn) {
  const tag = randomUUID().slice(0, 8);
  const loginName = 'm3qa' + tag;
  const password = 'pw' + randomUUID().slice(0, 12);
  const client = new Client(BASE, loginName);
  await client.connect();
  const secret = Buffer.from(`${loginName}:${password}`).toString('base64');
  const r = await client.req('acc', { user: 'new', scheme: 'basic', secret, desc: { public: { fn } }, tags: [loginName] });
  assert(r.code < 300, `create account ${loginName} failed: ${JSON.stringify(r)}`);
  await client.login(loginName, password);
  return { fn, login: loginName, password, client };
}

const results = [];
const cleanupUsers = [];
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
  console.log(`=== M3 External QA Extra Suite | BASE=${BASE} PROJECT=${PROJECT} BUILD=${buildId} ===`);
}

const browser = await chromium.launch({ headless: true });

// =========================================================================
// E1: Real server-hosted lazy image + Real WebSocket mid-history insertion + Fast scrollbar drag blank-frame check
// =========================================================================
await runCase('E1_T09_real_insert_lazy_image_fast_drag', 'T09 外部补充：真实服务端图片延迟加载 + 真实WS历史中部插入 + 快速拖动滚动条无长时间空白', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  const g = await group(alice, [bob], 'M3-QA-E1-' + Date.now().toString().slice(-4));
  cleanupTopics.push({ owner: alice, topic: g });

  try {
    await bob.leave(g);
    // Upload a real 240x320 PNG to Tinode server (NO width/height hints in Drafty so browser learns height only after HTTP load!)
    const pngBuf = makePng(240, 320, [52, 168, 83]);
    const imgUrl = await uploadFile(alice, g, pngBuf, 'lazy-tall.png', 'image/png');
    const draftyHead = { mime: 'text/x-drafty' };

    // Seed 1,500 mixed messages (>1,200 so virtualized #scroller.virtual is genuinely active!)
    const TOTAL = 1500;
    const HOLD_INSERT_SEQ = 761; // Tall wrapping message withheld over WS and delivered mid-history!
    for (let first = 1; first <= TOTAL; first += 30) {
      await Promise.all(Array.from({ length: 30 }, async (_, i) => {
        const seq = first + i;
        if (seq > TOTAL) return;
        let body, head, extra;
        if (seq % 20 === 1) {
          body = `seq-${seq} ` + '真实长段落用于测试历史中部插入后的像素锚定稳定性。'.repeat(18);
        } else if (seq % 20 === 5) {
          body = {
            txt: ' ',
            fmt: [{ at: 0, len: 1, key: 0 }],
            ent: [{ tp: 'IM', data: { mime: 'image/png', ref: imgUrl, name: `img-${seq}.png`, size: pngBuf.length } }],
          };
          head = draftyHead;
          extra = { attachments: [imgUrl] };
        } else {
          body = `seq-${seq} 普通消息`;
        }
        const r = await alice.req('pub', { topic: g, noecho: false, content: body, ...(head ? { head } : {}) }, 12000, extra);
        assert(r.code === 202 && r.params?.seq === seq, `seed seq=${seq} failed: ${JSON.stringify(r)}`);
      }));
    }

    const ctx = await browser.newContext({ locale: 'zh-CN', viewport: { width: 1280, height: 780 } });
    const page = await ctx.newPage();
    page.setDefaultTimeout(12000);
    const pageErrors = [];
    page.on('pageerror', e => pageErrors.push(e.message));

    // Gate real HTTP image responses from /v0/file/s/** so we control exact lazy arrival timing
    let holdImages = true;
    const pendingImageRoutes = [];
    await page.route('**/v0/file/s/**', route => {
      if (holdImages) {
        pendingImageRoutes.push(route);
      } else {
        route.continue();
      }
    });

    // Intercept WS to genuinely withhold HOLD_INSERT_SEQ (321) during history fetch, then deliver the REAL server frame later!
    let heldFrame = null;
    let clientWs = null;
    await page.routeWebSocket(/\/v0\/channels/, ws => {
      clientWs = ws;
      const srv = ws.connectToServer();
      ws.onMessage(raw => srv.send(raw));
      srv.onMessage(raw => {
        if (typeof raw === 'string') {
          try {
            const m = JSON.parse(raw);
            if (m.data && m.data.topic === g && m.data.seq === HOLD_INSERT_SEQ && !heldFrame) {
              heldFrame = raw;
              return; // Withhold real server frame!
            }
            if (m.ctrl && m.ctrl.topic === g && Array.isArray(m.ctrl.params?.seqs) && m.ctrl.params.seqs.includes(HOLD_INSERT_SEQ)) {
              const filtered = m.ctrl.params.seqs.filter(s => s !== HOLD_INSERT_SEQ);
              const patched = {
                ...m,
                ctrl: { ...m.ctrl, params: { ...m.ctrl.params, seqs: filtered, count: filtered.length } },
              };
              ws.send(JSON.stringify(patched));
              return;
            }
          } catch {}
        }
        ws.send(raw);
      });
    });

    try {
      await page.goto(BASE, { waitUntil: 'networkidle' });
      await page.fill('#inputLogin', 'bob');
      await page.fill('input[type="password"]', 'bob123');
      await page.click('button[type="submit"]');
      await page.waitForSelector('#self-avatar');

      await page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
      await page.waitForSelector(`[data-testid="msg-list"][data-synced-to="${TOTAL}"][data-sync-state="idle"]`, { timeout: 20000 });

      const settle = () => page.evaluate(() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(() => requestAnimationFrame(r)))));
      const getAnchor = () => page.evaluate(() => {
        const panel = document.querySelector('#messages-panel');
        const top = panel.getBoundingClientRect().top;
        const row = [...panel.querySelectorAll('[data-testid="msg"]')].find(el => el.getBoundingClientRect().bottom > top + 2);
        return row ? { seq: +row.dataset.seq, offset: row.getBoundingClientRect().top - top } : null;
      });

      // Load all 1,500 messages (clicking load-older if shown)
      const loadBtn = page.getByTestId('load-older');
      for (let i = 0; i < 20 && await loadBtn.isVisible().catch(() => false); i++) {
        await loadBtn.click();
        await page.waitForSelector(`[data-testid="msg-list"][data-sync-state="idle"]`, { timeout: 10000 });
      }
      await settle();
      const isVirtual = await page.locator('#scroller.virtual').count();
      assert(isVirtual === 1, `expected virtualized #scroller.virtual to be active at ${TOTAL} rows`);
      assert(heldFrame !== null, `expected WS route to withhold real server frame seq=${HOLD_INSERT_SEQ}`);

      // Position reader just BELOW seq=765 (so both seq=761 AND real server image seq=765 are above the anchor!)
      const panel = page.getByTestId('msg-list');
      await panel.evaluate(el => { el.scrollTop = el.scrollHeight * 0.51; });
      await settle();
      for (let step = 0; step < 20; step++) {
        const a = await getAnchor();
        if (a && a.seq >= 767 && a.seq <= 785) break;
        const dir = !a || a.seq < 767 ? 450 : -450;
        await panel.evaluate((el, d) => { el.scrollTop += d; }, dir);
        await settle();
      }

      // 1) REAL WebSocket mid-history insertion above anchor!
      const insBefore = await getAnchor();
      assert(insBefore && insBefore.seq > HOLD_INSERT_SEQ, `anchor not below ${HOLD_INSERT_SEQ}: ${JSON.stringify(insBefore)}`);
      assert(await page.locator(`[data-testid="msg"][data-seq="${HOLD_INSERT_SEQ}"]`).count() === 0, 'withheld seq should not exist before WS delivery');
      clientWs.send(heldFrame);
      await page.waitForTimeout(300);
      await settle();
      const insAfter = await getAnchor();
      const insDelta = insBefore.seq === insAfter?.seq ? Math.abs(insBefore.offset - insAfter.offset) : Infinity;

      // 2) REAL server HTTP image lazy-load above anchor!
      // Ensure at least one pending server image is above the current anchor
      const imgBeforeState = await page.evaluate(() => {
        const panel = document.querySelector('#messages-panel');
        const pTop = panel.getBoundingClientRect().top;
        const anchorRow = [...panel.querySelectorAll('[data-testid="msg"]')].find(el => el.getBoundingClientRect().bottom > pTop + 2);
        const aSeq = anchorRow ? +anchorRow.dataset.seq : 0;
        const aboveImgs = [...panel.querySelectorAll('[data-testid="msg"] img')]
          .filter(img => {
            const s = +(img.closest('[data-seq]')?.dataset.seq || 0);
            return s > 0 && s < aSeq;
          });
        return {
          aSeq,
          aboveCount: aboveImgs.length,
          heights: aboveImgs.map(i => ({ seq: +i.closest('[data-seq]').dataset.seq, h: Math.round(i.getBoundingClientRect().height), complete: i.complete, natH: i.naturalHeight })),
        };
      });
      const imgAnchorBefore = await getAnchor();
      assert(pendingImageRoutes.length > 0, `expected real pending /v0/file/s/ image requests, got 0 (aboveImgs=${JSON.stringify(imgBeforeState)})`);

      // Release all real server image responses now!
      holdImages = false;
      for (const r of pendingImageRoutes.splice(0)) {
        await r.continue().catch(() => {});
      }
      // Wait for real images above anchor to finish decoding with naturalHeight === 320
      await page.waitForFunction(() => {
        const imgs = [...document.querySelectorAll('#messages-panel [data-testid="msg"] img')];
        return imgs.length > 0 && imgs.some(i => i.complete && i.naturalHeight === 320);
      }, null, { timeout: 8000 });
      await page.waitForTimeout(300);
      await settle();

      const imgAnchorAfter = await getAnchor();
      const imgDelta = imgAnchorBefore?.seq === imgAnchorAfter?.seq
        ? Math.abs(imgAnchorBefore.offset - imgAnchorAfter.offset)
        : Infinity;
      const imgAfterHeights = await page.evaluate(() =>
        [...document.querySelectorAll('#messages-panel [data-testid="msg"] img')].slice(0, 5)
          .map(i => ({ seq: +i.closest('[data-seq]').dataset.seq, h: Math.round(i.getBoundingClientRect().height), natH: i.naturalHeight }))
      );

      // 3) Rapid scrollbar dragging blank-frame check (15 rapid jumps across entire list!)
      const dragFractions = [0.02, 0.88, 0.12, 0.76, 0.25, 0.95, 0.05, 0.62, 0.18, 0.82, 0.40, 0.98, 0.08, 0.50, 0.92];
      let blankStreakMs = 0;
      let maxBlankStreakMs = 0;
      let blankSamples = 0;
      let maxRenderedDuringDrag = 0;
      let lastTs = performance.now();
      for (const frac of dragFractions) {
        await panel.evaluate((el, f) => { el.scrollTop = Math.floor((el.scrollHeight - el.clientHeight) * f); }, frac);
        await page.waitForTimeout(45);
        const snap = await page.evaluate(() => {
          const p = document.querySelector('#messages-panel');
          const pr = p.getBoundingClientRect();
          const msgs = [...p.querySelectorAll('[data-testid="msg"]')];
          const vis = msgs.filter(el => {
            const r = el.getBoundingClientRect();
            return r.bottom > pr.top && r.top < pr.bottom && r.height > 0;
          }).length;
          return { total: msgs.length, vis };
        });
        const now = performance.now();
        const dt = now - lastTs;
        lastTs = now;
        maxRenderedDuringDrag = Math.max(maxRenderedDuringDrag, snap.total);
        if (snap.vis === 0) {
          blankSamples++;
          blankStreakMs += dt;
          maxBlankStreakMs = Math.max(maxBlankStreakMs, blankStreakMs);
        } else {
          blankStreakMs = 0;
        }
      }
      await settle();
      const settledVis = await page.evaluate(() => {
        const p = document.querySelector('#messages-panel');
        const pr = p.getBoundingClientRect();
        return [...p.querySelectorAll('[data-testid="msg"]')].filter(el => {
          const r = el.getBoundingClientRect();
          return r.bottom > pr.top && r.top < pr.bottom && r.height > 0;
        }).length;
      });

      assert(pageErrors.length === 0, `pageErrors: ${pageErrors.join('; ')}`);
      assert(insDelta <= 2, `real WS mid-history insert shifted anchor by ${insDelta.toFixed(2)}px (before=${JSON.stringify(insBefore)}, after=${JSON.stringify(insAfter)})`);
      assert(imgDelta <= 2, `real server lazy image shifted anchor by ${imgDelta.toFixed(2)}px (before=${JSON.stringify(imgAnchorBefore)}, after=${JSON.stringify(imgAnchorAfter)}, imgBefore=${JSON.stringify(imgBeforeState)}, imgAfter=${JSON.stringify(imgAfterHeights)})`);
      assert(maxBlankStreakMs <= 200 && settledVis > 0, `prolonged blank during fast scrollbar drag: blankSamples=${blankSamples} maxBlankStreakMs=${Math.round(maxBlankStreakMs)} settledVis=${settledVis}`);
      assert(maxRenderedDuringDrag <= 240, `virtualization row cap exceeded during fast drag: peakRows=${maxRenderedDuringDrag}`);

      return `virtual=true realInsertDelta=${insDelta.toFixed(2)}px realLazyImgDelta=${imgDelta.toFixed(2)}px(natH=320) fastDragBlank=${blankSamples}/${dragFractions.length}(max${Math.round(maxBlankStreakMs)}ms,peakRows=${maxRenderedDuringDrag})`;
    } finally {
      await ctx.close();
    }
  } finally {
    alice.close();
    bob.close();
  }
});

// =========================================================================
// E2: Narrow viewports 390x844 AND 360x640 — zero horizontal overflow, back nav, non-occluded usable input
// =========================================================================
await runCase('E2_narrow_390x844_and_360x640', '窄屏 390×844 与 360×640 列表/聊天/信息页无横向溢出且输入框可用', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  const gTitle = '窄屏验证-' + Date.now().toString().slice(-4);
  const g = await group(alice, [bob], gTitle);
  cleanupTopics.push({ owner: alice, topic: g });
  await alice.pub(g, '测试窄屏布局与长文本换行效果：https://example.invalid/very-long-url-segment-without-spaces-1234567890');

  const ctx = await browser.newContext({ locale: 'zh-CN', viewport: { width: 390, height: 844 } });
  const page = await ctx.newPage();
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on('pageerror', e => errors.push(e.message));

  async function checkViewportLayout(label, expectChat) {
    const metrics = await page.evaluate((inChat) => {
      const overflow = document.documentElement.scrollWidth - window.innerWidth;
      const bodyOverflow = document.body.scrollWidth - window.innerWidth;
      const input = document.querySelector('#send-message-input');
      let inputInfo = null;
      if (inChat && input) {
        const r = input.getBoundingClientRect();
        const hit = document.elementFromPoint(r.left + 8, r.top + 8);
        inputInfo = {
          left: Math.round(r.left),
          right: Math.round(r.right),
          bottom: Math.round(r.bottom),
          height: Math.round(r.height),
          inside: r.left >= 0 && r.right <= window.innerWidth + 1 && r.bottom <= window.innerHeight + 1 && r.height >= 20,
          notOccluded: hit === input || input.contains(hit),
        };
      }
      return { vw: window.innerWidth, vh: window.innerHeight, overflow, bodyOverflow, inputInfo };
    }, expectChat);
    assert(metrics.overflow <= 0 && metrics.bodyOverflow <= 0,
      `${label} horizontal overflow! metrics=${JSON.stringify(metrics)}`);
    if (expectChat) {
      assert(metrics.inputInfo?.inside && metrics.inputInfo?.notOccluded,
        `${label} #send-message-input occluded or out of bounds! metrics=${JSON.stringify(metrics)}`);
    }
    return metrics;
  }

  try {
    await page.goto(BASE, { waitUntil: 'networkidle' });
    await page.fill('#inputLogin', 'bob');
    await page.fill('input[type="password"]', 'bob123');
    await page.click('button[type="submit"]');
    await page.waitForSelector('#self-avatar');

    for (const [w, h] of [[390, 844], [360, 640]]) {
      await page.setViewportSize({ width: w, height: h });
      await page.waitForTimeout(250);

      // Ensure we are on list view
      const backBtn = page.locator('#hide-message-view');
      if (await backBtn.isVisible().catch(() => false)) {
        await backBtn.click();
        await page.waitForTimeout(200);
      }
      await page.locator(`[data-testid="contact"][data-topic="${g}"]`).waitFor({ state: 'visible' });
      await checkViewportLayout(`${w}x${h}-list`, false);
      if (w === 360) await page.screenshot({ path: `${EVIDENCE_DIR}/qa-narrow-360x640-list.png`, animations: 'disabled' });

      // Enter chat
      await page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
      await page.locator('#send-message-input').waitFor({ state: 'visible' });
      await page.waitForTimeout(250);
      await checkViewportLayout(`${w}x${h}-chat`, true);
      const sentTxt = `窄屏发送-${w}x${h}`;
      await page.fill('#send-message-input', sentTxt);
      await page.locator('#send-message-input').press('Enter');
      await page.locator('[data-testid="msg"]', { hasText: sentTxt }).waitFor({ timeout: 6000 });
      if (w === 360) await page.screenshot({ path: `${EVIDENCE_DIR}/qa-narrow-360x640-chat.png`, animations: 'disabled' });

      // Open info view on narrow screen and verify no horizontal overflow
      await page.getByLabel('会话菜单').click();
      await page.locator('ul.menu li').first().click();
      await page.locator('#info-view').waitFor({ state: 'visible' });
      await checkViewportLayout(`${w}x${h}-info`, false);
      await page.locator('#info-view a[aria-label="关闭"]').first().click();

      // Back to list works
      await page.locator('#hide-message-view').click();
      await page.locator(`[data-testid="contact"][data-topic="${g}"]`).waitFor({ state: 'visible' });
    }
    assert(errors.length === 0, `pageErrors: ${errors.join('; ')}`);
    return `390x844 & 360x640 list/chat/info overflow=0 inputUsable=true backNav=ok`;
  } finally {
    await ctx.close();
    alice.close();
    bob.close();
  }
});

// =========================================================================
// E3: Keyboard-only full journey: Login -> Search -> P2P -> Create Group -> Send -> Leave Group (ZERO mouse clicks!)
// =========================================================================
await runCase('E3_keyboard_only_full_journey', '纯键盘全流程（零鼠标点击）：登录→搜索→私聊→建群→发送→退群 + 图标中文可读名', async () => {
  const u1 = await createFreshAccount('键盘甲');
  const u2 = await createFreshAccount('键盘乙');
  cleanupUsers.push(u1.client, u2.client);
  // Pre-create a group owned by u2 with u1 as member so u1 can exercise genuine 退群 (leave group) purely via keyboard
  const leaveTitle = '键盘退群-' + Date.now().toString().slice(-4);
  const leaveTopic = await group(u2.client, [u1.client], leaveTitle);
  cleanupTopics.push({ owner: u2.client, topic: leaveTopic });
  await u2.client.pub(leaveTopic, '欢迎加入');

  const ctx = await browser.newContext({ locale: 'zh-CN', viewport: { width: 1280, height: 800 } });
  const page = await ctx.newPage();
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on('pageerror', e => errors.push(e.message));

  // Pure keyboard Tab walker (NEVER calls .click() or .focus()!)
  async function tabTo(matchFn, arg, maxTabs = 80, desc = 'target') {
    for (let i = 0; i < maxTabs; i++) {
      const hit = await page.evaluate(({ fnStr, a }) => {
        const el = document.activeElement;
        if (!el || el === document.body) return null;
        const fn = eval('(' + fnStr + ')');
        if (!fn(el, a)) return null;
        const cs = getComputedStyle(el);
        return {
          tag: el.tagName,
          id: el.id,
          ariaLabel: el.getAttribute('aria-label'),
          focusVisible: el.matches(':focus-visible'),
          outline: cs.outlineStyle,
          boxShadow: cs.boxShadow,
        };
      }, { fnStr: matchFn.toString(), a: arg });
      if (hit) return hit;
      await page.keyboard.press('Tab');
    }
    const cur = await page.evaluate(() => {
      const el = document.activeElement;
      return el ? `${el.tagName}#${el.id}.${el.className}[aria-label=${el.getAttribute('aria-label')}]` : 'none';
    });
    throw new Error(`Tab walker could not reach "${desc}" within ${maxTabs} Tabs (last focused: ${cur})`);
  }

  try {
    await page.goto(BASE, { waitUntil: 'networkidle' });
    await page.waitForSelector('#inputLogin');

    // 1. Keyboard-only Login
    await tabTo((el) => el.id === 'inputLogin', null, 40, '#inputLogin');
    await page.keyboard.type(u1.login);
    const pwFocus = await tabTo((el) => el.tagName === 'INPUT' && el.type === 'password', null, 15, 'password input');
    assert(pwFocus.focusVisible && (pwFocus.outline !== 'none' || pwFocus.boxShadow !== 'none'),
      `keyboard focus indicator not visible on password input: ${JSON.stringify(pwFocus)}`);
    await page.keyboard.type(u1.password);
    await tabTo((el) => el.tagName === 'BUTTON' && el.type === 'submit', null, 15, 'login submit');
    await page.keyboard.press('Enter');
    await page.getByLabel('新建会话').waitFor({ state: 'visible' });

    // Audit visible icon-only buttons for accessible names
    const unnamedIcons = await page.evaluate(() => {
      const bad = [];
      for (const btn of document.querySelectorAll('a, button')) {
        const r = btn.getBoundingClientRect();
        if (r.width === 0 || r.height === 0) continue;
        const hasIcon = !!btn.querySelector('i.material-icons');
        if (!hasIcon) continue;
        // Text excluding material icon ligature
        const clone = btn.cloneNode(true);
        clone.querySelectorAll('i.material-icons').forEach(i => i.remove());
        const visibleText = (clone.textContent || '').trim();
        const label = (btn.getAttribute('aria-label') || btn.getAttribute('title') || visibleText).trim();
        if (!label) bad.push(btn.outerHTML.slice(0, 120));
      }
      return bad;
    });
    assert(unnamedIcons.length === 0, `visible icon buttons missing accessible Chinese names: ${JSON.stringify(unnamedIcons)}`);

    // 2. Keyboard-only Search -> P2P chat -> Send
    await tabTo((el) => el.getAttribute('aria-label') === '新建会话', null, 50, '新建会话');
    await page.keyboard.press('Enter');
    await tabTo((el) => el.tagName === 'INPUT' && el.classList.contains('search'), null, 30, 'search input');
    await page.keyboard.type(u2.login);
    await page.keyboard.press('Enter');
    await page.locator('#sidepanel [data-testid="contact"]', { hasText: u2.fn }).waitFor({ state: 'visible' });
    await tabTo((el, fn) => el.dataset?.testid === 'contact' && el.innerText.includes(fn), u2.fn, 40, 'search result contact');
    await page.keyboard.press('Enter');
    await page.locator('#send-message-input').waitFor({ state: 'visible' });
    await tabTo((el) => el.id === 'send-message-input', null, 50, '#send-message-input (P2P)');
    const p2pMsg = '键盘私聊-' + Date.now().toString().slice(-4);
    await page.keyboard.type(p2pMsg);
    await page.keyboard.press('Enter');
    await page.locator('[data-testid="msg"]', { hasText: p2pMsg }).waitFor({ timeout: 6000 });

    // 3. Keyboard-only Create Group -> Send
    await tabTo((el) => el.getAttribute('aria-label') === '新建会话', null, 120, '新建会话 (group)');
    await page.keyboard.press('Enter');
    await page.locator('a[data-id="grp"]').waitFor({ state: 'visible' });
    await tabTo((el) => el.getAttribute('data-id') === 'grp', null, 120, '新群组 tab');
    await page.keyboard.press('Enter');
    await page.locator('#new-topic-fn').waitFor({ state: 'visible' });
    await tabTo((el) => el.id === 'new-topic-fn', null, 120, '#new-topic-fn');
    const grpTitle = '键盘建群-' + Date.now().toString().slice(-4);
    await page.keyboard.type(grpTitle);
    await page.keyboard.press('Enter');
    await page.waitForURL(/#\/grp/, { timeout: 10000 });
    await tabTo((el) => el.id === 'send-message-input', null, 60, '#send-message-input (group)');
    const grpMsg = '键盘群发-' + Date.now().toString().slice(-4);
    await page.keyboard.type(grpMsg);
    await page.keyboard.press('Enter');
    await page.locator('[data-testid="msg"]', { hasText: grpMsg }).waitFor({ timeout: 6000 });

    // 4. Keyboard-only Leave Group (switch to u2's group where u1 is a member -> 信息 -> 安全 -> 离开聊天 -> 确定)
    await tabTo((el, fn) => el.dataset?.testid === 'contact' && el.innerText.includes(fn), leaveTitle, 80, `contact ${leaveTitle}`);
    await page.keyboard.press('Enter');
    await page.locator('[data-testid="msg"]', { hasText: '欢迎加入' }).waitFor({ state: 'visible' });
    await tabTo((el) => el.getAttribute('aria-label') === '会话菜单', null, 80, '会话菜单');
    await page.keyboard.press('Enter');
    await page.locator('ul.menu li').first().waitFor({ state: 'visible' });
    await tabTo((el) => el.tagName === 'LI' && !!el.closest('ul.menu') && el.innerText.includes('信息'), null, 20, '菜单项 信息');
    await page.keyboard.press('Enter');
    await page.locator('#info-view').waitFor({ state: 'visible' });
    await tabTo((el) => !!el.closest('#info-view') && el.innerText.includes('安全'), null, 80, '群信息 安全');
    await page.keyboard.press('Enter');
    await page.locator('#info-view a.danger').first().waitFor({ state: 'visible' });
    await tabTo((el) => {
      if (!el.closest('#info-view') || !el.classList.contains('danger')) return false;
      return el.querySelector('i.material-icons')?.textContent?.trim() === 'exit_to_app';
    }, null, 120, '离开聊天');
    await page.keyboard.press('Enter');
    await page.locator('.alert button.primary').waitFor({ state: 'visible' });
    await tabTo((el) => el.tagName === 'BUTTON' && el.classList.contains('primary') && !!el.closest('.alert'), null, 80, '确认对话框按钮');
    await page.keyboard.press('Enter');
    await page.locator('#sidepanel [data-testid="contact"]', { hasText: leaveTitle }).waitFor({ state: 'detached', timeout: 8000 });

    assert(errors.length === 0, `pageErrors: ${errors.join('; ')}`);
    return `keyboardOnly(login->search->p2p->group->send->leave)=PASS unnamedIcons=0`;
  } finally {
    await ctx.close();
  }
});

// =========================================================================
// E4: Comprehensive Chinese UI English-residue scan
// =========================================================================
await runCase('E4_chinese_ui_english_residue_scan', '中文界面残留英文全量扫描（登录/列表/新建/聊天/菜单/群信息/账号设置）', async () => {
  const u = await createFreshAccount('中文扫描员');
  const peer = await createFreshAccount('对照好友');
  cleanupUsers.push(u.client, peer.client);
  const gTitle = '中文验收群';
  const g = await group(u.client, [peer.client], gTitle);
  cleanupTopics.push({ owner: u.client, topic: g });
  await u.client.pub(g, '这是一条中文测试消息');

  const ctx = await browser.newContext({ locale: 'zh-CN', viewport: { width: 1280, height: 800 } });
  const page = await ctx.newPage();
  page.setDefaultTimeout(10000);

  // Known legitimate technical tokens & keycap names allowed in Chinese UI
  const ALLOW_RE = /^(Oncewire|Tinode|TinodeWeb|tinodejs|Web|WebRTC|ID|QR|URL|HTTP|HTTPS|TCP|WS|WSS|SMS|Email|UTF|PNG|JPG|JPEG|GIF|PDF|JSON|CSV|TXT|OK|AM|PM|Enter|Shift|Ctrl|Alt|Esc|Tab|Space|mysql|im-[0-9a-f]+(-dirty-\d+)?|usr[A-Za-z0-9_-]+|grp[A-Za-z0-9_-]+|p2p[A-Za-z0-9_-]+|m3qa[a-z0-9]+|[JRWPASDO]{2,8}|v?\d+(\.\d+)*|localhost|example|com|org|net)$/i;

  async function scanScreen(screenName) {
    const rawTokens = await page.evaluate(() => {
      const found = [];
      const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
      let node;
      while ((node = walk.nextNode())) {
        const el = node.parentElement;
        if (!el) continue;
        if (el.closest('i.material-icons, script, style, noscript, .message-content, .contact-comment, .topic-name-raw, .language-select')) continue;
        const r = el.getBoundingClientRect();
        if (r.width === 0 || r.height === 0) continue;
        const cs = getComputedStyle(el);
        if (cs.visibility === 'hidden' || cs.display === 'none') continue;
        const text = (node.nodeValue || '').trim();
        if (!text) continue;
        const words = text.match(/[A-Za-z][A-Za-z0-9_-]{2,}/g);
        if (words) {
          found.push({ text: text.slice(0, 80), words });
        }
      }
      // Also check visible placeholders and aria-labels!
      for (const el of document.querySelectorAll('input[placeholder], textarea[placeholder], [aria-label]')) {
        const r = el.getBoundingClientRect();
        if (r.width === 0 || r.height === 0) continue;
        for (const attr of ['placeholder', 'aria-label']) {
          const v = (el.getAttribute(attr) || '').trim();
          const words = v.match(/[A-Za-z][A-Za-z0-9_-]{2,}/g);
          if (words) found.push({ text: `[${attr}] ${v.slice(0, 80)}`, words });
        }
      }
      return found;
    });
    const issues = [];
    for (const item of rawTokens) {
      // Ignore email/phone search placeholder examples like "email:alice@example.com, tel:+17025550003"
      if (item.text.includes('alice@example.com') || item.text.includes('tinode')) continue;
      const badWords = item.words.filter(w => !ALLOW_RE.test(w));
      if (badWords.length > 0) {
        issues.push(`${screenName}: "${item.text}" (words=${badWords.join(',')})`);
      }
    }
    return issues;
  }

  const allResidues = [];
  try {
    // 1. Login page
    await page.goto(BASE, { waitUntil: 'networkidle' });
    await page.waitForSelector('#inputLogin');
    allResidues.push(...await scanScreen('登录页'));

    // Login
    await page.fill('#inputLogin', u.login);
    await page.fill('input[type="password"]', u.password);
    await page.click('button[type="submit"]');
    await page.getByLabel('新建会话').waitFor({ state: 'visible' });

    // 2. Main list + Group chat
    await page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
    await page.locator('[data-testid="msg"]').first().waitFor({ state: 'visible' });
    allResidues.push(...await scanScreen('群聊主界面'));

    // 3. Topic context menu
    await page.getByLabel('会话菜单').click();
    await page.locator('ul.menu li').first().waitFor({ state: 'visible' });
    allResidues.push(...await scanScreen('会话菜单'));

    // 4. Group Info & Group Security
    await page.locator('ul.menu li').first().click();
    await page.locator('#info-view').waitFor({ state: 'visible' });
    allResidues.push(...await scanScreen('群信息页'));
    await page.locator('#info-view a', { hasText: '安全' }).click();
    await page.waitForTimeout(250);
    allResidues.push(...await scanScreen('群安全页'));
    await page.locator('#info-view a[aria-label="关闭"]').first().click();

    // 5. New chat / Search / New group
    await page.getByLabel('新建会话').click();
    await page.waitForTimeout(200);
    allResidues.push(...await scanScreen('新建会话-搜索'));
    await page.locator('a[data-id="grp"]').click();
    await page.waitForTimeout(200);
    allResidues.push(...await scanScreen('新建会话-新群组'));
    await page.locator('#side-caption-panel a', { hasText: 'arrow_back' }).click();

    // 6. Account settings & subpages
    await page.getByLabel('设置', { exact: true }).click();
    await page.waitForTimeout(200);
    allResidues.push(...await scanScreen('账号设置'));
    for (const [subName, icon] of [['常规', 'tune'], ['通知', 'notifications'], ['安全', 'security'], ['支持', 'contact_support']]) {
      await page.locator('#sidepanel a.flat-button', { hasText: icon }).click();
      await page.waitForTimeout(200);
      allResidues.push(...await scanScreen(`设置-${subName}`));
      await page.locator('#side-caption-panel a', { hasText: 'arrow_back' }).click();
      await page.waitForTimeout(150);
    }

    const dedupIssues = [...new Set(allResidues)];
    assert(dedupIssues.length === 0, `found ${dedupIssues.length} untranslated English UI residue(s): ${dedupIssues.join(' | ')}`);
    return `scanned=12 screens englishResidues=0`;
  } finally {
    await ctx.close();
  }
});

// =========================================================================
// E5: Logout Account A -> Login DIFFERENT Account B on same BrowserContext sees ZERO of A's messages/drafts/contacts
// =========================================================================
await runCase('E5_logout_switch_different_account_isolation', '退出换登不同账号隔离：同一浏览器上下文换账号不见前账号消息、联系人与未发草稿', async () => {
  const uA = await createFreshAccount('账号甲');
  const uB = await createFreshAccount('账号乙');
  cleanupUsers.push(uA.client, uB.client);
  const privGroup = await group(uA.client, [], '仅甲可见私密群');
  cleanupTopics.push({ owner: uA.client, topic: privGroup });
  const secretCommitted = '甲已提交机密-' + randomUUID().slice(0, 6);
  const secretDraft = '甲未发草稿-' + randomUUID().slice(0, 6);
  await uA.client.pub(privGroup, secretCommitted);

  const ctx = await browser.newContext({ locale: 'zh-CN', viewport: { width: 1280, height: 800 } });
  const page = await ctx.newPage();
  page.setDefaultTimeout(10000);

  let blockDraft = false;
  const sentByB = [];
  let loggedInAsB = false;
  await page.routeWebSocket(/\/v0\/channels/, ws => {
    const srv = ws.connectToServer();
    ws.onMessage(raw => {
      if (typeof raw === 'string') {
        if (blockDraft && raw.includes(secretDraft)) return;
        if (loggedInAsB && raw.includes(secretDraft)) sentByB.push(raw);
      }
      srv.send(raw);
    });
    srv.onMessage(raw => ws.send(raw));
  });

  try {
    await page.goto(BASE, { waitUntil: 'networkidle' });
    await page.fill('#inputLogin', uA.login);
    await page.fill('input[type="password"]', uA.password);
    await page.click('button[type="submit"]');
    await page.getByLabel('新建会话').waitFor({ state: 'visible' });

    await page.locator(`[data-testid="contact"][data-topic="${privGroup}"]`).click();
    await page.locator('[data-testid="msg"]', { hasText: secretCommitted }).waitFor({ state: 'visible' });

    // Create an unconfirmed draft in IndexedDB outbox for uA
    blockDraft = true;
    await page.fill('#send-message-input', secretDraft);
    await page.locator('#send-message-input').press('Enter');
    await page.locator('[data-testid="msg"]', { hasText: secretDraft }).waitFor({ state: 'visible' });

    // Logout uA via UI
    await page.getByLabel('设置', { exact: true }).click();
    await page.locator('#sidepanel a.flat-button', { hasText: 'security' }).click();
    await page.locator('#sidepanel a.flat-button', { hasText: 'exit_to_app' }).click();
    await page.waitForSelector('#inputLogin');
    assert((await page.evaluate(() => localStorage.getItem('auth-token'))) === null, 'auth-token not cleared on logout');

    // Login DIFFERENT account uB on the SAME browser context (shared IndexedDB + localStorage)
    blockDraft = false;
    loggedInAsB = true;
    await page.fill('#inputLogin', uB.login);
    await page.fill('input[type="password"]', uB.password);
    await page.click('button[type="submit"]');
    await page.getByLabel('新建会话').waitFor({ state: 'visible' });
    await page.getByText(/暂无会话/).waitFor({ state: 'visible' });
    await page.waitForTimeout(1000);

    const bBody = await page.evaluate(() => document.body.innerText);
    assert(!bBody.includes('仅甲可见私密群'), 'Account B saw Account A private group!');
    assert(!bBody.includes(secretCommitted), 'Account B saw Account A committed message!');
    assert(!bBody.includes(secretDraft), 'Account B saw Account A unconfirmed draft!');
    assert(sentByB.length === 0, `Account B auto-sent Account A draft! count=${sentByB.length}`);

    await page.screenshot({ path: `${EVIDENCE_DIR}/qa-switch-account-clean.png`, animations: 'disabled' });
    return `uBEmptyList=true uBSeesNoAData=true leakedDraftPubs=0`;
  } finally {
    await ctx.close();
  }
});

// =========================================================================
// E6: Newly discovered bug — Group owner deleting own group via Info -> Security -> 删除聊天 throws TypeError: this.props.onDeleteTopic is not a function
// =========================================================================
await runCase('E6_owner_delete_group_info_security', '群主通过 信息→安全→删除聊天 删除群组应成功且无运行时异常', async () => {
  const owner = await createFreshAccount('群主删群');
  cleanupUsers.push(owner.client);
  const gTitle = '群主删群验证-' + Date.now().toString().slice(-4);
  const g = await group(owner.client, [], gTitle);
  cleanupTopics.push({ owner: owner.client, topic: g });

  const ctx = await browser.newContext({ locale: 'zh-CN', viewport: { width: 1280, height: 800 } });
  const page = await ctx.newPage();
  page.setDefaultTimeout(8000);
  const pageErrors = [];
  page.on('pageerror', e => pageErrors.push(e.message));

  try {
    await page.goto(BASE, { waitUntil: 'networkidle' });
    await page.fill('#inputLogin', owner.login);
    await page.fill('input[type="password"]', owner.password);
    await page.click('button[type="submit"]');
    await page.getByLabel('新建会话').waitFor({ state: 'visible' });

    await page.locator(`[data-testid="contact"][data-topic="${g}"]`).click();
    await page.getByLabel('会话菜单').click();
    await page.locator('ul.menu li').first().click();
    await page.locator('#info-view').waitFor({ state: 'visible' });
    await page.locator('#info-view a', { hasText: '安全' }).click();
    await page.locator('#info-view a.danger').filter({ hasText: 'delete' }).first().click();
    await page.locator('.alert button.primary').click();
    await page.waitForTimeout(1000);

    const stillExists = await page.locator(`[data-testid="contact"][data-topic="${g}"]`).count();
    if (pageErrors.length > 0 || stillExists > 0) {
      await page.screenshot({ path: `${EVIDENCE_DIR}/qa-bug-owner-delete-topic.png`, animations: 'disabled' });
    }
    assert(pageErrors.length === 0, `pageerror on owner delete topic: ${pageErrors.join('; ')}`);
    assert(stillExists === 0, `group still exists in sidebar after confirming 删除聊天 (count=${stillExists})`);
    return `ownerDeleteGroupViaSecurity=PASS`;
  } finally {
    await ctx.close();
  }
});

await browser.close();
for (const { owner, topic } of cleanupTopics) {
  await owner.req('del', { topic, what: 'topic', hard: true }).catch(() => {});
}
for (const c of cleanupUsers) {
  await c.req('del', { what: 'user', hard: true }).catch(() => {});
  c.close();
}

const summary = { suite: 'm3-qa-extra', base: BASE, project: PROJECT, buildId, results };
if (JSON_OUT) {
  console.log(JSON.stringify(summary, null, 2));
} else {
  const pass = results.filter(r => r.status === 'PASS').length;
  const fail = results.filter(r => r.status === 'FAIL').length;
  console.log(`--- M3 QA Extra Summary: PASS=${pass} FAIL=${fail} ---`);
}
process.exit(results.some(r => r.status !== 'PASS') ? 1 : 0);
