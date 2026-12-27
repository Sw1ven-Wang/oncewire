import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {sql, sleep, until, cmid, group, CMID} from './lib/tn.mjs';
import {
  PROJECT,
  box,
  docker,
  mode,
  observations,
  now,
  hist,
  pair,
  send,
  acks,
  audit,
  snapshot,
  settled,
  base,
} from './lib/notifications.mjs';

const which = process.argv[2],
  nodes = [0, 1, 2].map((i) => 'tinode-' + i);
const data = {case: which, started: now(), timeline: []},
  pairs = [];
async function open(opt) {
  const p = await pair(opt);
  pairs.push(p);
  return p;
}
const ctl = (cmd, c) => docker(cmd, box(c));
const dc = (...args) => execFileSync('scripts/lab.sh', ['cluster', 'compose', ...args], {stdio: 'ignore'});
const metrics = (name) => docker('exec', box(name), 'wget', '-qO-', 'http://127.0.0.1:6061/metrics');
const seen = (p) => observations().filter((x) => x.event.startsWith(p.instance + '/'));
function inspect(p) {
  return JSON.parse(
    docker(
      'exec',
      '-e',
      'ONCEWIRE_NOTIFY_ROLE=inspect',
      '-e',
      'ONCEWIRE_NOTIFY_INSPECT=' + p.instance,
      box('notify'),
      './tinode'
    )
  );
}
const num = (p, cond = 'TRUE') =>
  +sql(`SELECT COUNT(*) FROM notify_outbox o WHERE instance='${p.instance}' AND ${cond}`);
const change = (p, set) => sql(`UPDATE subscriptions SET ${set} WHERE userid=${p.to} AND topic='${p.topic}'`);
async function batch(p, n) {
  const out = await Promise.all(Array.from({length: n}, () => send(p)));
  assert.ok(
    out.every((r) => r.code === 202),
    'unexpected online result ' + JSON.stringify(acks(out))
  );
}
function sample(p, label) {
  const row = {time: now(), label, ...snapshot(p.instance)};
  data.timeline.push(row);
  return row;
}
function finish(p, final) {
  data.final = final;
  data.peak_open = Math.max(...data.timeline.map((x) => x.open));
  data.peak_age_ms = Math.max(...data.timeline.map((x) => x.oldest_ms));
  data.online = acks(p.requests);
  data.kafka = inspect(p);
  assert.equal(data.kafka.first, final.events);
  const rows = seen(p);
  data.receiver = hist(rows.map((x) => x.result));
  data.unique_accepted = new Set(rows.filter((x) => x.result === 'accepted').map((x) => x.event)).size;
  assert.equal(data.unique_accepted, final.accepted);
}
async function recover(p, n, ms = 45000) {
  const start = Date.now();
  for (;;) {
    const last = sample(p, 'recover');
    if (last.events === n && !last.open && !last.unpublished) {
      data.catchup_ms = Date.now() - start;
      finish(p, last);
      assert.equal(last.tasks, n);
      assert.equal(last.accepted, n);
      return;
    }
    if (Date.now() - start > ms) throw Error('recovery deadline');
    await sleep(500);
  }
}
async function pause(service, ms) {
  const p = await open();
  const start = Date.now();
  ctl('pause', service);
  try {
    sample(p, 'paused');
    const steps = ms >= 60000 ? 12 : 2;
    for (let i = 0; i < steps; i++) {
      await batch(p, 8);
      sample(p, 'publish');
      await sleep(Math.max(0, start + (ms * (i + 1)) / steps - Date.now()));
    }
    const last = sample(p, 'before resume');
    if (service === 'kafka') assert.equal(last.unpublished, p.requests.length);
    else assert.equal(last.unplanned, p.requests.length);
    data.audit = audit(p);
  } finally {
    ctl('unpause', service);
  }
  data.pause_ms = Date.now() - start;
  await recover(p, p.requests.length);
}
async function crash(point) {
  const p = await open();
  const services = point === 'planned' ? ['notify'] : nodes;
  const name = '/tmp/notify-' + point;
  for (const c of services) docker('exec', box(c), 'touch', name + '.arm');
  await batch(p, 12);
  const victim = await until(
    () =>
      services.find((c) => {
        try {
          docker('exec', box(c), 'test', '-f', name + '.hit');
          return true;
        } catch {
          return false;
        }
      }),
    15000,
    'crash barrier'
  );
  data.victim = victim;
  for (const c of services) docker('exec', box(c), 'rm', '-f', name + '.arm');
  // Exercise the same WebSocket and topic while the fault is already active.
  await batch(p, 4);
  data.while_blocked = acks(p.requests.slice(-4));
  const last = sample(p, 'at barrier');
  if (point === 'planned') assert.ok(last.unplanned < 16);
  else assert.equal(last.unpublished, 16);
  data.audit = audit(p);
  ctl('kill', victim);
  sample(p, 'killed');
  if (point === 'planned') ctl('start', victim);
  try {
    await recover(p, 16);
    if (point === 'planned') {
      await until(
        () => /tinode_notify_total\{result="replayed"\} [1-9]/.test(metrics('notify')),
        30000,
        'committed plans replayed'
      );
      data.replayed = Number(metrics('notify').match(/tinode_notify_total\{result="replayed"\} (\d+)/)[1]);
    }
    if (point === 'published' || point === 'claim') {
      if (point === 'published') assert.ok(data.kafka.duplicates > 0);
      data.takeover = nodes
        .filter((n) => n !== victim)
        .some((n) => /tinode_notify_total\{result="published"\} [1-9]/.test(metrics(n)));
      assert.ok(data.takeover);
    }
  } finally {
    if (point !== 'planned') {
      ctl('start', victim);
      await sleep(10000);
    }
  }
}
async function capacity() {
  // Force a full observation in the disposable database, without filling the host disk.
  const [noEvent, noTask, normal] = [await open(), await open(), await open()];
  const gauge = (service, kind) =>
    Number(
      metrics(service)
        .split('\n')
        .find((line) => line.startsWith('tinode_notify{kind="' + kind + '"} '))
        ?.split(' ')[1]
    );
  const sampleFull = async (events, tasks) => {
    sql(
      "UPDATE kvmeta SET createdat=UTC_TIMESTAMP(3),value=JSON_SET(value,'$.events'," +
        events +
        ",'$.tasks'," +
        tasks +
        ") WHERE `key`='notify:v1:stats'"
    );
    await until(
      () => nodes.every((n) => gauge(n, 'events') === events) && gauge('notify', 'tasks') === tasks,
      6000,
      'full sample'
    );
  };
  try {
    await sampleFull(262144, 0);
    await batch(noEvent, 1);
    data.route2 = audit(noEvent, 2);
    assert.equal(num(noEvent), 0);
    assert.ok(nodes.some((n) => /tinode_notify_total\{result="dropped"\} [1-9]/.test(metrics(n))));
    await sampleFull(0, 1048576);
    await batch(noTask, 1);
    data.task_capacity = audit(noTask);
    const skipped = await settled(noTask, 1, 6000);
    assert.equal(skipped.tasks, 0);
    assert.equal(skipped.skipped, 1);
    assert.equal(num(noTask, "reason='task_capacity'"), 1);
    assert.match(metrics('notify'), /tinode_notify_total\{result="task_capacity"\} [1-9]/);
  } finally {
    sql("UPDATE kvmeta SET createdat='1970-01-01' WHERE `key`='notify:v1:stats'");
  }
  await until(() => gauge('notify', 'tasks') < 1048576);
  await batch(normal, 1);
  data.resumed = audit(normal);
  data.final = await settled(normal, 1);
  assert.equal(data.final.accepted, 1);
  assert.equal(seen(noEvent).length + seen(noTask).length, 0);
}
async function policy() {
  const cases = [
    'read',
    'muted',
    'left',
    'recalled',
    'hidden',
    'expired',
    'instance_changed',
    'no_device',
    'received',
    'online',
    'self',
    'account_gone',
  ];
  const items = {};
  ctl('pause', 'notify');
  try {
    for (const label of cases) {
      const p = (items[label] = await open({
        online: ['online', 'left', 'instance_changed'].includes(label),
        recipient: label === 'no_device' ? 0 : 1,
        sender: label === 'self' ? 1 : 0,
      }));
      assert.equal((await send(p)).code, 202);
      data[label] = {...audit(p)};
      switch (label) {
        case 'read':
          change(p, 'readseqid=1');
          break;
        case 'muted':
          change(p, "modewant=REPLACE(modewant,'P','')");
          break;
        case 'received':
          change(p, 'recvseqid=1');
          break;
        case 'self':
          sql(`UPDATE subscriptions SET readseqid=1 WHERE topic='${p.topic}'`);
          break;
        case 'account_gone':
          sql(`UPDATE users SET state=30 WHERE id=${p.to}`);
          break;
        case 'left':
          assert.ok((await p.b.req('del', {topic: p.a.uid, what: 'topic'})).code < 300);
          break;
        case 'recalled':
          sql(`UPDATE messages SET deletedat=UTC_TIMESTAMP(3),delid=1,content=NULL WHERE topic='${p.topic}'`);
          break;
        case 'hidden':
          sql(`INSERT INTO dellog(topic,deletedfor,delid,low,hi) VALUES('${p.topic}',${p.to},1,1,2)`);
          break;
        case 'expired':
          sql(`UPDATE notify_outbox SET expiresat=UTC_TIMESTAMP(3) WHERE instance='${p.instance}'`);
          break;
        case 'instance_changed': {
          const del = (a, b) => a.req('del', {topic: b.uid, what: 'topic', hard: true});
          assert.ok((await del(p.a, p.b)).code < 300);
          await sleep(200);
          assert.ok((await del(p.b, p.a)).code < 300);
          await sleep(300);
          const joined = await p.a.sub(p.b.uid);
          assert.ok(joined.params?.instance && joined.params.instance !== p.instance);
          break;
        }
      }
    }
  } finally {
    ctl('unpause', 'notify');
  }
  for (const label of cases) {
    const p = items[label],
      s = await settled(p, 1);
    const rows = seen(p);
    const reasons = sql(
      `SELECT COALESCE(NULLIF(q.reason,''),NULLIF(o.reason,''),q.state) FROM notify_outbox o LEFT JOIN notify_tasks q ON q.msgid=o.msgid WHERE instance='${p.instance}' ORDER BY 1`
    ).split('\n');
    data[label].reasons = reasons;
    if (['online', 'received', 'self'].includes(label)) {
      assert.equal(rows.length, 1);
      assert.ok(rows[0].silent);
      assert.equal(rows[0].self, label === 'self');
      data[label].silent = true;
    } else {
      assert.equal(rows.length, 0);
      assert.equal(s.skipped, 1);
      assert.deepEqual(reasons, [label === 'hidden' ? 'recalled' : label]);
    }
  }
}
async function correctness() {
  const p = await open({online: true, recipient: 2, sender: 1});
  const id = cmid();
  assert.equal((await send(p, id)).code, 202);
  assert.ok((await send(p, id)).dup);
  for (const prefix of ['FAULTprecommit-', 'FAULTcommiterr-', 'FAULTlost-']) {
    const k = prefix + cmid();
    const first = await send(p, k);
    assert.equal(first.code, prefix === 'FAULTcommiterr-' ? 202 : 500);
    const retry = await send(p, k);
    assert.equal(retry.code, 202);
    assert.equal(retry.dup, prefix !== 'FAULTprecommit-');
    // The verified duplicate is the only positive answer for FAULTlost.
    if (prefix === 'FAULTlost-') retry.verified = true;
  }
  await until(() => p.b.data.filter((x) => x.topic === p.a.uid).length >= 4);
  assert.equal((await p.a.pub(p.b.uid, 'unnumbered')).code, 202);
  const final = await settled(p, 5);
  assert.equal(final.tasks, 15);
  assert.equal(final.accepted_tasks, 15);
  assert.equal(+sql(`SELECT COUNT(*) FROM messages WHERE topic='${p.topic}' AND notifyroute=1`), 5);
  data.final = final;
  data.online = acks(p.requests);
  data.faults = {rolledBack: 1, commitVerified: 1, unknownThenVerified: 1};
  const actual = seen(p);
  assert.ok(actual.length === 15 && actual.every((x) => x.silent && !x.legacy));
  assert.equal(actual.filter((x) => x.self).length, 5);
  assert.equal(new Set(actual.map((x) => x.event)).size, 5);
  data.silent = actual.length;
  data.kafka = inspect(p);
  assert.equal(data.kafka.first, 5);
  docker('exec', '-e', 'ONCEWIRE_NOTIFY_ROLE=inspect', '-e', 'ONCEWIRE_NOTIFY_POISON=1', box('notify'), './tinode');
  await until(
    () => ['bad_record', 'missing'].every((k) => new RegExp('result="' + k + '"\\} [1-9]').test(metrics('notify'))),
    15000,
    'bad input skipped'
  );
  data.poison = 'skipped';
  const g = await group(p.a, [p.b], 'badge');
  assert.equal((await p.a.pub(g, 'badge', {[CMID]: cmid()})).code, 202);
  await until(() => observations().some((x) => x.legacy && !x.self && x.badge === 6), 10000, 'group badge');
  data.group_badge = 6;
  assert.equal(num(p), 5);
  const edit = await p.a.pub(p.b.uid, 'edited', {replace: ':1', [CMID]: cmid()});
  assert.equal(edit.code, 202);
  assert.equal(num(p), 5);
  data.non_candidates = +sql(
    `SELECT COUNT(*) FROM messages WHERE (topic='${p.topic}' AND seqid=6 OR topic='${g}') AND notifyroute=0`
  );
  assert.equal(data.non_candidates, 2);
}
async function provider(which) {
  const p = await open();
  const sendMode = which === 'device_gone' ? 'transient' : which;
  mode(sendMode);
  await batch(p, 1);
  data.audit = audit(p);
  if (which === 'disconnect' || which === 'device_gone') {
    await until(() => snapshot(p.instance).retry_tasks === 1);
    if (which === 'device_gone') sql(`DELETE FROM devices WHERE userid=${p.to}`);
    mode('accepted');
  }
  const last = await settled(p, 1);
  data.final = last;
  data.seen = hist(seen(p).map((x) => x.result));
  if (which === 'permanent') assert.equal(last.failed, 1);
  if (which === 'disconnect') {
    assert.equal(last.accepted, 1);
    assert.equal(data.seen.disconnect, 1);
    assert.equal(data.seen.accepted, 1);
  }
  if (which === 'device_gone') {
    assert.equal(last.skipped, 1);
    assert.equal(
      sql(`SELECT q.reason FROM notify_tasks q JOIN notify_outbox o USING(msgid) WHERE instance='${p.instance}'`),
      'device_gone'
    );
  }
}
async function compare(legacy, slow) {
  const p = await open(),
    n = 80;
  mode(slow ? 'slow' : 'transient');
  await batch(p, n);
  data.audit = audit(p, legacy ? 0 : 1);
  if (slow) {
    if (legacy) await sleep(3500);
    else data.final = await settled(p, n, 60000);
  } else {
    await sleep(3000);
    data.outage = legacy ? null : sample(p, 'transient');
    mode('accepted');
    if (legacy) await sleep(1500);
    else await recover(p, n, 60000);
  }
  const rows = seen(p);
  assert.ok(rows.every((r) => r.legacy === legacy));
  data.attempts = rows.length;
  data.received = new Set(rows.filter((x) => x.result === 'accepted' || x.result === 'slow').map((x) => x.event)).size;
  data.lost = n - data.received;
  if (legacy) {
    assert.ok(data.lost > 0);
    assert.equal(num(p), 0);
  } else assert.equal(data.lost, 0);
}
async function volumeLoss() {
  const p = await open();
  ctl('stop', 'notify');
  await batch(p, 24);
  await until(() => num(p, 'publishedat IS NOT NULL') === 24);
  data.audit = audit(p);
  sample(p, 'before loss');
  dc('rm', '-sf', 'kafka');
  docker('volume', 'rm', PROJECT + '_notify-log');
  dc('up', '-d', '--no-deps', 'kafka');
  await sleep(14000);
  ctl('start', 'notify');
  await sleep(5000);
  assert.equal(sample(p, 'after loss').unplanned, 24);
  const cutoff = now().replace(/\.\d+Z$/, 'Z');
  data.requeued = execFileSync('scripts/requeue-notify.sh', [cutoff], {encoding: 'utf8'}).trim();
  await recover(p, 24, 90000);
}
async function web() {
  const {chromium} = await import('playwright');
  const p = await open();
  p.b.close();
  const browser = await chromium.launch({headless: true});
  try {
    const page = await browser.newPage();
    const frames = [];
    page.on('websocket', (ws) =>
      ws.on('framesent', (f) => {
        try {
          const x = JSON.parse(f.payload);
          if (x.note?.what === 'recv') frames.push(1);
        } catch {}
      })
    );
    const [name, pass] = p.b.secret.split(':');
    await page.goto(base(2), {waitUntil: 'networkidle'});
    await page.fill('#inputLogin', name);
    await page.fill('input[type="password"]', pass);
    await page.click('button[type="submit"]');
    await page.waitForSelector('#self-avatar');
    await sleep(1200);
    ctl('pause', 'notify');
    try {
      await batch(p, 1);
      await sleep(6500);
    } finally {
      ctl('unpause', 'notify');
    }
    data.recv_frames = frames.length;
    data.recvseq = +sql(`SELECT recvseqid FROM subscriptions WHERE topic='${p.topic}' AND userid=${p.to}`);
    data.attached = +sql(`SELECT online FROM notify_outbox WHERE instance='${p.instance}'`);
    data.final = await settled(p, 1);
    data.silent = seen(p)[0]?.silent;
    assert.equal(data.attached, 0);
    assert.equal(data.silent, data.recvseq >= 1);
  } finally {
    await browser.close();
  }
}
mode('clear');
try {
  switch (which) {
    case 'quick':
      await pause('kafka', 3000);
      break;
    case 'kafka':
    case 'notify':
      await pause(which, 60000);
      break;
    case 'claim':
    case 'published':
    case 'planned':
      await crash(which);
      break;
    case 'capacity':
      await capacity();
      break;
    case 'policy':
      await policy();
      break;
    case 'correctness':
      await correctness();
      break;
    case 'permanent':
    case 'disconnect':
    case 'device_gone':
      await provider(which);
      break;
    case 'volume':
      await volumeLoss();
      break;
    case 'web':
      await web();
      break;
    case 'old-slow':
    case 'new-slow':
    case 'old-transient':
    case 'new-transient':
      await compare(which.startsWith('old'), which.endsWith('slow'));
      break;
    default:
      throw Error('unknown experiment');
  }
  data.ok = true;
} finally {
  data.ended = now();
  mode('accepted');
  for (const p of pairs) p.close();
  console.log(JSON.stringify(data));
}
