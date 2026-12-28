import {execFileSync, spawn} from 'node:child_process';
import {createHash} from 'node:crypto';
import {createInterface} from 'node:readline';
import {readFileSync} from 'node:fs';
import WS from 'ws';
import {Client, CMID, cmid, group, sleep, until} from './tn.mjs';

export const base = 'http://127.0.0.1:6551';
export const now = () => Math.round(performance.timeOrigin + performance.now());
export const sha = data => createHash('sha256').update(data).digest('hex');
export const [profile, build] = readFileSync('.run/k8s/profile', 'utf8').trim().split(' ');
export const requireOK = (b, code) => { if (!b) throw Error(code); };
export function kube(args, input) {
  return execFileSync('deploy/k8s/lab.sh', ['kubectl', ...args], {input, encoding: 'utf8', stdio: 'pipe'}).trim();
}
export const sql = q => kube(['exec', '-i', 'db-0', '--', 'sh', '-c',
  'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -N -B tinode'], q);
const services = JSON.parse(kube(['get', 'svc', '-o', 'json'])).items;
export function backend(value) {
  const ip = value?.split(', ').at(-1)?.split(':')[0];
  const name = services.find(s => s.spec.clusterIP === ip)?.metadata.name;
  return /^edge-[012]$/.test(name) ? +name.slice(-1) : null;
}

export async function connect(name, preferred, login = true) {
  const c = new Client(base, name);
  c.firstData = new Map();
  class Socket extends WS {
    constructor(url) {
      super(url, {headers: preferred == null ? {} : {Cookie: 'im_start=' + preferred}});
      this.on('upgrade', r => {c.edge = backend(r.headers['x-im-backend']);});
      this.on('close', code => {c.closedAt = now(); c.closeCode = code;});
      this.on('message', b => {
        const m = JSON.parse(b);
        if (m.ctrl?.code === 205 && /shutdown/i.test(m.ctrl.text)) c.notice = now();
        if (m.pres?.what === 'term') c.term = now();
        if (m.data && !c.firstData.has(m.data.seq)) c.firstData.set(m.data.seq,now());
      });
    }
  }
  try {
    const hi = await c.connect(Socket);
    requireOK(hi.code < 300 && c.edge != null && (preferred == null || c.edge === preferred), 'protocol-edge');
    if (login) await c.login(name);
    return c;
  } catch (e) {
    c.close();
    throw e;
  }
}

export async function fixture() {
  const title = 'Lab' + cmid().slice(0, 9);
  const users = [];
  try {
    for (const [edge, name] of ['alice', 'bob', 'carol'].entries()) users.push(await connect(name, edge));
    const topic = await group(users[2], users.slice(0, 2), title);
    requireOK(/^grp[A-Za-z0-9_-]+$/.test(topic), 'bad-topic');
    return {title, topic};
  } finally {
    users.forEach(c => c.close());
  }
}

// No protocol content, credential, database identifier or topic name is logged.
export function fault(mode, node, rows) {
  const proc = spawn('python3', ['-B', 'deploy/k8s/fault.py', mode, String(node)],
    {stdio: ['pipe', 'pipe', 'pipe']});
  createInterface({input: proc.stdout}).on('line', line => rows.push(JSON.parse(line)));
  proc.stderr.resume();
  proc.stdin.on('error',()=>{});
  const result = new Promise(resolve => proc.on('close', code => resolve(code === 0)));
  result.release = () => proc.stdin.end('recovered\n');
  return result;
}

export function reconcile(topic, ledger) {
  requireOK(/^grp[A-Za-z0-9_-]+$/.test(topic), 'bad-topic');
  const data = sql("SELECT m.seqid,d.cmid,SUBSTRING_INDEX(a.uname,':',-1),SHA2(JSON_UNQUOTE(m.content),256),"
    + "m.deletedat IS NULL AND m.`from`=d.userid,t.id "
    + "FROM messages m LEFT JOIN msgdedup d ON d.topic=m.topic AND d.seqid=m.seqid "
    + "LEFT JOIN auth a ON d.userid=a.userid AND a.scheme='basic' JOIN topics t ON t.name=m.topic "
    + "WHERE m.topic='" + topic + "' ORDER BY m.seqid");
  const rows = data ? data.split('\n').map(r => r.split('\t')) : [];
  const seen = new Set(), bad = new Set();
  for (const [i, [seq, key, name, hash, valid, instance]] of rows.entries()) {
    const m = ledger.get(key);
    if (!m || +seq !== i+1 || m.seq !== +seq || m.name !== name || sha(m.text) !== hash ||
        valid !== '1' || instance !== rows[0][5] || seen.has(key)) bad.add(i);
    seen.add(key);
  }
  const accepted = [...ledger.values()].filter(m => m.ack).length;
  return {rows: rows.length, accepted, unknown: ledger.size-accepted, mismatch: bad.size,
    missing: [...ledger].filter(([k, m]) => m.ack && !seen.has(k)).length,
    duplicates: rows.length-seen.size};
}

export async function browserUser(browser, name, edge, f, ledger, password = name + '123') {
  const ctx = await browser.newContext({viewport: {width: 1100, height: 820}});
  await ctx.addCookies([{name: 'im_start', value: String(edge), url: base}]);
  const page = await ctx.newPage();
  page.setDefaultTimeout(12000);
  const dev = await ctx.newCDPSession(page);
  const u = {name, ctx, page, routes: [], upgrades: new Map(), opens: [], closes: [], notice: [], terms: [], ack: [],
    seen: new Map(), paints: new Map(), rejected: [], inflight: new Map(), hi: []};
  await dev.send('Network.enable');
  // Record the HTTP result separately from a failed hi after a successful upgrade.
  dev.on('Network.webSocketCreated', e => u.upgrades.set(e.requestId,{at: now()}));
  dev.on('Network.webSocketFrameError', e => {
    const status = e.errorMessage.match(/Unexpected response code: (\d{3})/);
    const attempt = u.upgrades.get(e.requestId);
    if (attempt && !attempt.status && status) Object.assign(attempt,{status:+status[1], end:now()});
  });
  dev.on('Network.webSocketHandshakeResponseReceived', e => {
    const attempt = u.upgrades.get(e.requestId);
    if (attempt) Object.assign(attempt,{status:e.response.status, end:now()});
    const addr = Object.entries(e.response.headers).find(([k]) => k.toLowerCase() === 'x-im-backend');
    if (e.response.status === 101) u.routes.push(backend(addr?.[1]));
  });
  page.on('websocket', socket => {
    u.opens.push(now());
    const joins = new Set();
    socket.on('framesent', ({payload}) => {
      if (payload[0] !== '{') return;
      const {sub, pub:m} = JSON.parse(payload);
      if (f.trace && sub?.topic === f.topic) joins.add(sub.id);
      if (!m || m.topic !== f.topic) return;
      const key = m.head?.[CMID], text = m.content.txt ?? m.content;
      if (!ledger.has(key)) ledger.set(key, {text, name, at: now()});
      u.inflight.set(m.id, key);
    });
    socket.on('framereceived', ({payload}) => {
      if (payload[0] !== '{') return;
      const {ctrl, pres, data} = JSON.parse(payload);
      if (f.trace && ctrl && joins.delete(ctrl.id)) f.trace.subscriptions.push([now(),ctrl.code]);
      if (f.trace && ctrl?.topic === f.topic && ctrl.params?.what === 'data' && ctrl.params.seqs) {
        f.trace.history.push(ctrl.params.seqs);
      }
      if (f.trace && data?.topic === f.topic) f.trace.frames.push([now(),data.seq,data.head?.[CMID]]);
      if (ctrl && !ctrl.topic && ctrl.code >= 400) u.hi.push(ctrl.code);
      if (data?.topic === f.topic && !u.seen.has(data.seq)) u.seen.set(data.seq, now());
      if (pres?.what === 'term' && pres.src === f.topic) u.terms.push(now());
      if (ctrl?.code === 205 && /shutdown/i.test(ctrl.text)) u.notice.push(now());
      if (!ctrl || !u.inflight.has(ctrl.id)) return;
      const item = ledger.get(u.inflight.get(ctrl.id));
      u.inflight.delete(ctrl.id);
      if (ctrl.code === 202 && ctrl.params?.seq) {
        item.ack = now(); item.seq = ctrl.params.seq; u.ack.push(item);
      } else u.rejected.push(ctrl.code);
    });
    socket.on('close', () => {u.closes.push([now(), u.inflight.size]); u.inflight.clear();});
  });
  await page.goto(base, {waitUntil: 'domcontentloaded'});
  await page.fill('#inputLogin', name);
  await page.fill('input[type=password]', password);
  const keep = page.locator('#save-token');
  if (await keep.count() && (await keep.innerText()).trim() === 'check_box_outline_blank') await keep.click();
  await page.click('button[type=submit]');
  await page.waitForSelector('#self-avatar');
  await ctx.clearCookies();
  await page.locator('#sidepanel ul.contact-box li', {hasText: f.title}).first().click();
  u.input = page.locator('#send-message-input');
  await u.input.waitFor();
  requireOK(u.routes[0] === edge, 'browser-edge');
  await page.evaluate(() => {
    const painted = new Map(), duplicates = new Set();
    window.lab = {painted, duplicates, outOfOrder:false};
    const scan = () => {
      const present = new Set();
      let previous = 0;
      for (const el of document.querySelectorAll('[data-testid=msg]')) {
        const seq = +el.dataset.seq, id = el.dataset.cmid;
        if (!id || !seq || seq >= 0xfffffff) continue;
        if (seq < previous) window.lab.outOfOrder = true;
        previous = seq;
        if (present.has(seq) || (painted.has(seq) && painted.get(seq).id !== id)) duplicates.add(seq);
        present.add(seq);
        if (!painted.has(seq)) painted.set(seq, {id, at: Math.round(performance.timeOrigin + performance.now()),
          text: el.innerText});
      }
    };
    scan();
    new MutationObserver(scan).observe(document.body,
      {childList: true, attributes: true, subtree: true, characterData: true});
  });
  return u;
}

export async function send(u, text) {
  await u.input.fill(text);
  await u.input.press('Enter');
}

export async function paints(u) {
  const r = await u.page.evaluate(() => ({entries: [...window.lab.painted], duplicates: window.lab.duplicates.size}));
  u.paints = new Map(r.entries);
  u.duplicates = r.duplicates;
  return u.paints;
}

export async function verifyDOM(u, ledger, n, timeout) {
  const untilAt = now() + timeout;
  let direction = -1;
  for (;;) {
    await paints(u);
    if (u.paints.size >= n || now() >= untilAt) break;
    const older = u.page.getByTestId('load-older');
    if (await older.isVisible()) await older.click({timeout: 500}).catch(() => {});
    // Jumping directly to the first row skips virtualized rows in the middle.
    direction = await u.page.locator('#messages-panel').evaluate((panel,dir) => {
      if (panel.scrollTop <= 1) dir = 1;
      if (panel.scrollTop + panel.clientHeight >= panel.scrollHeight - 1) dir = -1;
      panel.scrollTop += dir * Math.floor(.8 * panel.clientHeight);
      return dir;
    },direction);
    await sleep(80);
  }
  let bad = 0;
  for (const [seq, row] of u.paints) {
    const m = ledger.get(row.id);
    if (!m || m.seq !== seq || !row.text.includes(m.text)) bad++;
  }
  return {shown: u.paints.size, missing: Math.max(0, n-u.paints.size), bad, duplicates: u.duplicates};
}
