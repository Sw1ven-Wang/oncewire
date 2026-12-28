// Same-version recovery through the gateway. One JSON object per attempt, including timeouts.
import {chromium} from 'playwright';
import {appendFileSync} from 'node:fs';
import {execFileSync} from 'node:child_process';
import {CMID, cmid, sleep, until} from './lib/tn.mjs';
import {base, build, profile, requireOK, browserUser, connect, fixture, send, fault, reconcile,
  now, verifyDOM} from './lib/k8s.mjs';
import {pagination,transfers} from './lib/k8s-transfer.mjs';
import {combined} from './lib/k8s-optional.mjs';
import {steps} from './lib/k8s-steps.mjs';

const path = process.env.EVIDENCE || '.run/k8s/recovery.jsonl';
const sha = execFileSync('git', ['rev-parse', '--short', 'HEAD'], {encoding:'utf8'}).trim();
const pick = (lo, hi) => Math.round(lo + Math.random() * (hi-lo));
const contents = () => 'Lab' + cmid().replaceAll('-', '').slice(0, 15);
const limit = 90000;
function peak(events, window) {
  return Math.max(0, ...events.map(t => events.filter(v => v >= t && v < t+window).length));
}

class Writer {
  constructor(topic, ledger, name = 'carol') {
    Object.assign(this, {topic, ledger, name, replies: [], refused: {}, uncertain: [], sockets: [], attempts: []});
  }
  async join(node) {
    if (!this.c || this.c.closed) {
      if (this.c) {
        await sleep(pick(1000, 3000));
        this.attempts.push(now());
      }
      this.c = await connect(this.name, node);
      this.sockets.push(this.c);
    }
    const r = await this.c.req('sub', {topic: this.topic}, 900);
    return r.code < 400;
  }
  async publish(stop) {
    const id = cmid(), item = {text: contents(), name: this.name, at: now()};
    this.ledger.set(id, item);
    let retry = false;
    while (now() < stop()) {
      if (this.c.closed || retry) {
        try {
          if (!await this.join()) {await sleep(70); continue;}
        } catch {await sleep(70); continue;}
      }
      const t = now();
      const r = await this.c.req('pub', {topic: this.topic, content: item.text, head: {[CMID]: id}}, 650)
        .catch(() => null);
      if (r?.code === 202 && r.params?.seq) {
        item.ack = now(); item.seq = r.params.seq;
        this.replies.push([t, item.ack, item.seq, item.at]);
        return true;
      }
      if (r?.code >= 400) this.refused[r.code] = (this.refused[r.code] ?? 0)+1;
      else this.uncertain.push([t, now(), this.c.closed]);
      retry = !r || r.code === 409 || r.code === 503;
      await sleep(55);
    }
    return false;
  }
  async pump(stop, rate = 8) {
    while (!this.end && now() < stop()) {
      const t = now();
      if (!await this.publish(stop)) return;
      await sleep(Math.max(5, 1000/rate - now() + t));
    }
  }
  close() { this.end = true; this.c?.close(); }
}

// Additional idle channels exercise the SDK's first backoff distribution. The two
// logged-in web pages run the actual bundled SDK, including all further backoff.
async function cohort(count, round) {
  const sockets = await Promise.all(Array.from({length: count}, () => connect('idle', 0, false)));
  const attempts = [], restored = [], first = Array(count).fill(null);
  let active = true;
  for (const [index,c] of sockets.entries()) c.ws.on('close', async () => {
    for (let i = 0; active; i++) {
      const delay = 1000 * 2 ** Math.min(i, 4);
      // Stable per trial and channel, so the two builds get the same delays.
      const rand = Math.abs(Math.sin((round*100+index)*817+i) * 1e6) % 1;
      await sleep(delay * (1 + 2*rand));
      if (!active) return;
      attempts.push(now());
      try {
        const next = await connect('idle', null, false);
        if (!i) first[index] = true;
        if (!active) next.close(); else restored.push(next);
        return;
      } catch { if (!i) first[index] = false; }
    }
  });
  return {sockets, attempts, restored, first, close() {active = false; [...sockets, ...restored].forEach(c => c.close());}};
}

function summarize(r, users, speaker, pool, start, edge) {
  const dt = t => t == null ? null : t-start;
  const attempts = [...pool.attempts, ...speaker.attempts, ...users.flatMap(u => u.opens.filter(t => t >= start))];
  const sockets = [...pool.sockets, ...speaker.sockets];
  r.channels = {closed: sockets.filter(c => c.closedAt >= start).length +
      users.reduce((n, u) => n+u.closes.filter(([t]) => t >= start).length, 0),
    notified: sockets.filter(c => c.notice >= start).length +
      users.reduce((n,u) => n+u.notice.filter(t => t >= start).length, 0),
    idle: pool.sockets.length, reconnectedIdle: pool.restored.length, firstIdle: pool.first,
    protocolAttempts: speaker.attempts.map(dt),
    attempts: attempts.map(dt).sort((a,b) => a-b), peak100: peak(attempts,100),
    closeMs: sockets.filter(c => c.closedAt >= start).map(c => dt(c.closedAt)),
    protocolEdges: speaker.sockets.map(c => c.edge)};
  r.web = users.map(u => ({routes: u.routes, opens: u.opens.filter(t => t>=start).map(dt),
    upgrades: [...u.upgrades.values()].filter(m => m.at>=start).map(m => [dt(m.at),m.status??0,dt(m.end)]),
    closes: u.closes.filter(([t]) => t>=start).map(([t]) => dt(t)),
    notices: u.notice.filter(t => t>=start).map(dt), term: u.terms.filter(t => t>=start).map(dt),
    rejected: u.rejected, controlErrors: u.hi, acks: u.ack.filter(m => m.at >= start).map(m => dt(m.ack))}));
  r.cut = dt(edge);
  r.refused = speaker.refused;
  r.attemptTimeouts = speaker.uncertain.length;
  r.unknownAtDisconnect = users.flatMap(u => u.closes.filter(([t]) => t>=start))
    .reduce((n,[,k]) => n+k,0) + speaker.uncertain.filter(x => x[2]).length;
  const stream = speaker.replies;
  r.acks = stream.map(([t,a,n]) => [dt(t),dt(a), n]);
  r.worstGap = Math.max(0,...stream.slice(1).map(([,a],i) => a-stream[i][1]));
  const before = stream.filter(([,a]) => a <= edge).at(-1);
  const after = stream.find(([t]) => t >= edge);
  r.breakGap = before && after ? after[1]-before[1] : null;
}

function reportTimings(users, speaker, zero, cut, historyAt) {
  const delta = t => t != null && t >= cut && t <= zero+limit ? t-zero : null;
  const fresh = users.map(u => u.ack.find(m => m.at >= cut));
  const head = speaker.replies.find(r => r[3] >= cut);
  const fence = Math.max(head?.[2]||0, ...fresh.map(m => m?.seq||0));
  const times = users.map((u, i) => {
    const history = Array.from({length: fence}, (_, j) => u.paints.get(j+1)?.at);
    return [delta(fresh[i]?.ack),delta(u.seen.get(fresh[1-i]?.seq)),
      history.length && history.every(Boolean) ? delta(Math.max(...history)) : null];
  });
  const received = speaker.sockets.map(c => c.firstData.get(fresh[0]?.seq)).find(Boolean);
  times.push([delta(head?.[1]),delta(received),delta(historyAt)]);
  const missing = times.filter(a => a.includes(null)).length;
  return {clients: times, fence, missing, sessions: 1, lost: +(missing > 0),
    session: [0,1,2].map(i => times.some(a => a[i] == null) ? null : Math.max(...times.map(a => a[i])))};
}

async function experiment(browser, kind, round, shared, target) {
  const started = now(), mode = kind.split('-')[0];
  const victim = target ?? (kind.endsWith('owner') ? 2 : 0);
  const access = victim !== 2 && mode !== 'db' && mode !== 'cut';
  const rows = [], r = {sha, build, profile, kind, round, started, events: rows};
  const extra = [], streams = [];
  let users = [], pool, speaker, pending, pump, finish = started + limit, done = false;
  let uploading, reading, transfer;
  try {
    const {f, ledger} = shared || {f: await fixture(), ledger: new Map()};
    users = shared?.users || await Promise.all(['alice','bob'].map((name,i) => browserUser(browser,name,i,f,ledger)));
    speaker = new Writer(f.topic,ledger);
    requireOK(await speaker.join(access ? victim : 1), 'speaker-sub');
    pool = await cohort(kind==='delete-access' || kind==='kill-access' ? 16 : 0, round);
    const stop = () => finish;
    if (kind === 'delete-files' || kind === 'delete-hot-owner') {
      for (const [n,name] of ['alice','bob'].entries()) {
        const w = new Writer(f.topic,ledger,name);
        extra.push(w);
        requireOK(await w.join(n),'extra-sub');
      }
      if (kind === 'delete-files') {
        const initial = 240;
        await Promise.all([speaker,...extra].map(async w => {
          for (let i=0; i<initial/3; i++) {
            requireOK(await w.publish(stop),'seed');
            await sleep(98);
          }
        }));
        extra.forEach(w => w.close());
        transfer = await transfers(f.topic,r.files={});
        reading = pagination(f.topic,ledger,initial,r.history={}).then(()=>true,()=>false);
      } else {
        for (const w of extra) streams.push(w.pump(stop));
      }
    }
    pump = speaker.pump(stop);
    await until(() => speaker.replies.length >= 3);
    if (transfer) await until(()=>r.history.pages?.length >= 3,8000,'pagination-started');
    const watcher = async () => {
      while (!done && now() < finish) {
        const t = now();
        let status;
        try {
          const res = await fetch(base + '/build-id.txt', {signal: AbortSignal.timeout(1200)});
          status = res.status;
          await res.arrayBuffer();
        } catch {status = 0;}
        r.http.push([t,status,now()-t]);
        await sleep(210);
      }
    };
    r.http = [];
    const watch = ['db','cut'].includes(mode) ? watcher() : null;
    pending = fault(mode,victim,rows);
    if (transfer) uploading = transfer.finish(pending).then(()=>true,()=>false);
    const first = await until(() => rows.find(e => e.event === 'start'),6000,'fault');
    const zero = first.at;
    finish = zero + limit;
    const event = name => rows.find(e => e.event === name)?.at;
    let cut;
    try {
      cut = await until(() => {
        if (['db','cut'].includes(mode)) return event('restore');
        if (access && !shared) return users[0].closes.find(([t]) => t>=zero)?.[0];
        return mode.endsWith('kill') ? event('killed') : event('drain: master') || event('Cluster shut down') || event('processGone');
      }, finish-now(),'boundary');
      const markers = users.map(() => contents());
      await Promise.all(users.map((u,i) => send(u, markers[i])));
      await until(() => users.every((u,i) => u.ack.some(m => m.text === markers[i])) &&
        speaker.replies.some(m => m[3]>=cut),
        finish-now(),'new-202');
    } finally {
      if (watch) await pending;
      done = true;
      speaker.end = true;
      extra.forEach(w => {w.end=true;});
      await Promise.all([pump,watch,...streams]);
      r.sql = reconcile(f.topic,ledger);
      summarize(r,users,speaker,pool,zero,cut);
      if (extra.length) {
        r.extra = extra.map(w => ({accepted:w.replies.length,refused:w.refused,
          timeouts:w.uncertain.length,acks:w.replies.map(pair=>pair[1]-zero)}));
      }
    }
    const history = async () => {
      const marker = users[0].ack.find(m => m.at>=cut);
      const seqs = new Set();
      let before = r.sql.rows + 1;
      r.readback = [];
      await until(async () => {
        try {
          if (!await speaker.join()) return false;
          while (before > 1 && now() < finish) {
            const got = await speaker.c.history(f.topic,{before,limit:80});
            for (const m of got) {
              if (m.seq < before && ledger.get(m.head?.[CMID])?.seq === m.seq) seqs.add(m.seq);
            }
            if (!seqs.has(before-1)) return false;
            while (seqs.has(before-1)) before--;
            r.readback.push(seqs.size);
          }
          return seqs.has(marker.seq) && seqs.size === r.sql.rows;
        } catch {return false;}
      }, finish-now(),'history');
      return now();
    };
    const [historyAt, dom] = await Promise.all([history(), Promise.all(users.map(u =>
      verifyDOM(u,ledger,r.sql.rows,Math.max(1, finish-now()))))]);
    r.dom = dom;
    r.recovery = reportTimings(users,speaker,zero,cut,historyAt);
    if (mode.startsWith('absent')) pending.release();
    r.faultOK = await pending;
    if (transfer) requireOK((await uploading) && (await reading),'transfer');
    await until(() => pool.restored.length === pool.sockets.length, finish-now(), 'idle-restored');
    requireOK(JSON.stringify(reconcile(f.topic,ledger))===JSON.stringify(r.sql),'late-write');
    summarize(r,users,speaker,pool,zero,cut);
    const checks = rows.filter(e => e.event === 'sample');
    r.peerDrops = checks.filter(e => [...e.ready].some((v,i) => i!==victim && v==='0')).length;
    if (/^(absent|same|new)/.test(mode)) r.steps = steps(r);
    requireOK(r.faultOK && !r.recovery.lost && !r.sql.unknown && !r.sql.mismatch && !r.sql.duplicates &&
      !r.sql.missing && dom.every(v => !v.bad && !v.duplicates && !v.missing && v.shown===r.sql.rows), 'reconcile');
    if (mode !== 'db') requireOK(!r.peerDrops,'peer-readiness');
    if (mode === 'db' || mode === 'cut') {
      requireOK(checks.some(e => e.ready === (mode==='db'?'000':'011')), 'readiness');
      requireOK(!r.channels.closed,'lost-connection');
    }
    if (profile==='all') await combined(r.optional={});
    r.ok = true;
  } catch (e) {
    r.error = e.message.match(/^[a-zA-Z0-9-]+$/)?.[0] ||
      e.message.match(/^timeout waiting for [a-zA-Z0-9-]+$/)?.[0] || e.name;
    r.line = e.stack?.match(/(?:k8s-recovery|k8s)\.mjs:\d+/)?.[0];
    r.recovery ??= {clients:[[null,null,null],[null,null,null],[null,null,null]], missing:3,
      sessions:1,lost:1,session:[null,null,null]};
  } finally {
    done = true;
    finish = now();
    speaker?.close(); pool?.close();
    if (transfer && !uploading) transfer.cancel();
    extra.forEach(w => w.close());
    if (!shared) await Promise.all(users.map(u => u.ctx.close()));
    if (mode.startsWith('absent') && !r.recovery?.fence) pending?.release();
    await pending;
    r.duration = now()-started;
    appendFileSync(path,JSON.stringify(r)+'\n');
    console.log(kind,round,r.ok?'ok':r.error,r.duration,r.breakGap,r.recovery.session,r.sql?.accepted);
  }
  return r;
}

const cases = (process.argv[2] || 'delete-access,delete-owner').split(',');
const repeats = +(process.argv[3] || 1);
const browser = await chromium.launch({headless:true});
try {
  for (let i=1; i<=repeats; i++) {
    for (const kind of cases) {
      if (kind === 'series') {
        const f = await fixture(), ledger = new Map();
        const users = await Promise.all(['alice','bob'].map((n,k) => browserUser(browser,n,k,f,ledger)));
        try {
          for (let n=0; n<3; n++) {
            const r = await experiment(browser,'delete-series',n+1,{users,f,ledger},n);
            requireOK(r.ok,'series-incomplete');
          }
        } finally {await Promise.all(users.map(u=>u.ctx.close()));}
        continue;
      }
      const r = await experiment(browser,kind,i);
      if (kind.startsWith('kill-') || kind.startsWith('same')) {
        const reset = {sha,profile,build,kind:'reset',round:i,events:[]};
        reset.ok = await fault('delete',kind.endsWith('owner')?2:0,reset.events);
        appendFileSync(path,JSON.stringify(reset)+'\n');
        requireOK(reset.ok,'reset');
      }
      requireOK(r.ok,'trial-failed');
    }
  }
} catch (e) {
  console.error(e.name, e.stack.match(/k8s-recovery.mjs:\d+/)?.[0]);
  process.exitCode=1;
} finally {
  await browser.close();
}
