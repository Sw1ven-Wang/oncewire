// Run only in the disposable project started by bench/global_rate.py.
import assert from 'node:assert/strict';
import {execFileSync, spawn, spawnSync} from 'node:child_process';
import {once} from 'node:events';
import {createHash} from 'node:crypto';
import {readFileSync} from 'node:fs';
import {Client, CMID, cmid, compose, group, metrics, quantile, signup, sleep, sql, until} from './lib/tn.mjs';

const {PROJECT, EXPECTED_BUILD, PORT0, RATE_REDIS, ONCEWIRE_RATE_REDIS_PASSWORD} = process.env;
assert.match(PROJECT, /^im-dev-rate-[0-9a-f]{12}$/);
assert.match(EXPECTED_BUILD, /^im-[0-9a-f]+$/);
assert.ok(+PORT0 >= 6501 && +PORT0 <= 6597);
const shared = RATE_REDIS === '1';
const redisBox = PROJECT + '-redis-1';
const nodes = [0, 1, 2];
const base = i => 'http://127.0.0.1:' + (+PORT0 + i % 3);
const clients = [], result = {}, now = () => new Date().toISOString();
const digest = value => createHash('sha256').update(value).digest('hex');
const key = c => 'oncewire:pub:v1:' + c.uid.slice(3);
const docker = (...args) => execFileSync('docker', args, {encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore']}).trim();
const redis = (...args) => execFileSync('docker', ['exec', '-e', 'REDISCLI_AUTH', redisBox, 'redis-cli', '--raw', ...args],
  {encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], env: {...process.env, REDISCLI_AUTH: ONCEWIRE_RATE_REDIS_PASSWORD}}).trim();
const range = n => Array.from({length: n}, (_, i) => i);
const histogram = arr => arr.reduce((m, k) => (m[k] = 1 + (m[k] || 0), m), {});
const ms = n => Math.round(n * 1000) / 1000;
const clock = () => {
  const [s, us] = redis('TIME').split('\n').map(Number);
  return s * 1e6 + us;
};
const history = async (c, topic, seq) => {
  const from = c.data.length;
  const r = await c.req('get', {topic, what: 'data', data: {since: seq, before: seq + 1, limit: 1}});
  assert.ok(r.code < 300 && r.params.count === 1);
  await until(() => c.data.slice(from).some(d => d.topic === topic && d.seq === seq));
};
const client = async i => {
  const c = await signup(base(i));
  clients.push(c);
  return c;
};
const message = (sender, topic) => ({sender, topic, id: cmid(), body: cmid()});
async function send(m) {
  const start = performance.now();
  const ctrl = await m.sender.req('pub', {topic: m.topic, head: {[CMID]: m.id}, content: m.body}, 16000);
  const {code, params: p = {}} = ctrl;
  const reason = code === 202 ? 'accepted' : code === 429 ? 'rate' : p.what || 'queue_full';
  assert.ok(code === 202 || code === 503 || code === 429);
  if (code === 202) assert.ok(p.seq > 0);
  else {
    assert.equal(p.seq, undefined);
    if (code === 429) assert.ok(p.what === 'rate' && p.retry_after > 0);
    if (reason === 'rate_unavailable') assert.ok(p.retry_after >= 1000 && p.retry_after <= 3000);
  }
  return {m, code, reason, seq: p.seq, duplicate: !!p.dup, retry: p.retry_after, start, took: ms(performance.now()-start)};
}

// Compare the message and dedup tables, including the topic lifetime, sender,
// exact sequence and a digest. No body or business ID goes into the report.
function snapshot(topic) {
  assert.match(topic, /^grp[\w-]+$/);
  const [instance, last] = sql(`SELECT id,seqid FROM topics WHERE name='${topic}'`).split('\t');
  return {topic, instance, last: +last};
}
function audit(before, requests) {
  const {topic, instance, last} = before;
  const expected = new Map(requests.filter(r => r.code === 202 && !r.duplicate).map(r => [r.seq, r.m]));
  const after = snapshot(topic);
  assert.equal(after.instance, instance);
  assert.equal(after.last, last + expected.size);
  const cond = `topic='${topic}' AND seqid>${last}`;
  const rows = sql(`SELECT m.seqid, SUBSTRING_INDEX(a.uname,':',-1), d.cmid, SHA2(JSON_UNQUOTE(m.content),256)
    FROM (SELECT * FROM messages WHERE ${cond}) m
    JOIN auth a ON a.userid=m.\`from\` AND a.scheme='basic'
    JOIN msgdedup d ON d.topic=m.topic AND d.userid=a.userid AND d.seqid=m.seqid
      AND d.cmid=JSON_UNQUOTE(JSON_EXTRACT(m.head,'$."x-im-cmid"')) ORDER BY m.seqid`).split('\n').filter(Boolean);
  for (const table of ['messages', 'msgdedup']) assert.equal(+sql(`SELECT COUNT(*) FROM ${table} WHERE ${cond}`), expected.size);
  assert.equal(rows.length, expected.size);
  for (const [i, row] of rows.entries()) {
    const [seq, name, id, hash] = row.split('\t'), m = expected.get(+seq);
    assert.ok(m && +seq === last + i + 1 && m.sender.secret.split(':')[0] === name && m.id === id && digest(m.body) === hash);
  }
  return {instance, from: last, last: after.last, rows: rows.length, dedup: rows.length, checked: requests.length};
}

function reconcile(start, requests) {
  const end = metrics('cluster');
  const delta = k => end[k] - start[k];
  const failures = Object.fromEntries(['pool_wait', 'timeout', 'backend', 'circuit'].map(k =>
    [k, delta(`rate_unavailable_total{reason="${k}"}`)]));
  const server = {admitted: delta('rate_admitted_total'), enqueued: delta('publish_enqueued_total'),
    saved: delta('messages_saved_total{result="success"}'), duplicates: delta('publish_duplicates_total'),
    rate: delta('throttled_total{kind="rate"}'), failures};
  for (const k of ['rate_unavailable', 'queue_full', 'overload', 'other']) server[k] = delta(`publish_503_total{reason="${k}"}`);
  const received = histogram(requests.map(r => r.reason));
  for (const k of ['rate', 'rate_unavailable', 'queue_full', 'overload', 'other']) assert.equal(server[k], received[k] || 0, k);
  assert.equal(server.rate_unavailable, Object.values(failures).reduce((a, b) => a+b));
  assert.equal(server.admitted, requests.length - server.rate - server.rate_unavailable);
  assert.equal(server.enqueued, server.admitted - server.queue_full);
  assert.equal(server.saved + server.duplicates, received.accepted || 0);
  assert.equal(server.duplicates, requests.filter(r => r.duplicate).length);
  return {received, server, unknown: 0};
}

async function retry(m, seq) {
  const fresh = await send(m), duplicate = await send(m);
  assert.ok(fresh.code === 202 && !fresh.duplicate && duplicate.duplicate);
  assert.equal(fresh.seq, seq);
  assert.equal(duplicate.seq, seq);
  return [fresh, duplicate];
}

async function quota() {
  const owner = await client(0), topic = await group(owner, []), before = snapshot(topic);
  const sessions = [owner];
  for (const i of [1, 2]) {
    const c = new Client(base(i), 'node' + i);
    await c.connect();
    await c.login(...owner.secret.split(':'));
    c.secret = owner.secret;
    assert.ok(c.uid === owner.uid && (await c.sub(topic)).code < 300);
    sessions.push(c);
    clients.push(c);
  }
  const other = await client(1), separate = await group(other, []), otherBefore = snapshot(separate);
  // The three sockets cross the same barrier on every tick. No retry or
  // other account runs during this window, so every trace is one decision.
  const start = metrics('cluster'), jobs = [], barrier = performance.now() + 100;
  for (const i of range(150)) {
    await sleep(Math.max(0, barrier + i*20 - performance.now()));
    for (const c of sessions) jobs.push(send(message(c, topic)));
  }
  const requests = await Promise.all(jobs);
  result.codes = histogram(requests.map(r => r.code));
  result.by_node = sessions.map(c => histogram(requests.filter(r => r.m.sender === c).map(r => r.code)));
  result.initial = reconcile(start, requests);
  result.db = audit(before, requests);
  assert.ok(result.codes[202] > 30 && result.codes[429] && !result.codes[503]);
  if (shared) {
    const decisions = nodes.flatMap(n => {
      const log = spawnSync('docker', ['logs', PROJECT + '-tinode-' + n + '-1'], {encoding: 'utf8', maxBuffer: 8<<20});
      assert.equal(log.status, 0);
      return [...(log.stdout + log.stderr).matchAll(/event=rate redis_us=(\d+) wait_us=(\d+)/g)].map(m => [+m[1], +m[2]]);
    }).sort((a, b) => a[0] - b[0] || a[1] - b[1]);
    assert.equal(decisions.length, requests.length);
    const first = decisions[0][0], last = decisions.at(-1)[0];
    const upper = 30 + Math.floor((last-first)/100000);
    let allowed = 0;
    for (const [at, wait] of decisions) {
      if (!wait) allowed++;
      assert.ok(allowed <= 30 + Math.floor((at-first)/100000));
    }
    assert.equal(allowed, result.codes[202]);
    result.window = {first, last, upper, allowed, decisions};
  }
  const refused = requests.find(r => r.code === 429).m;
  const retried = await retry(refused, result.db.last+1);
  result.after_retry = audit(before, [...requests, ...retried]);
  result.retry = reconcile(start, [...requests, ...retried]);
  const work = range(90).map(() => send(message(owner, topic)));
  const calm = await Promise.all(range(10).map(() => send(message(other, separate))));
  const busy = await Promise.all(work);
  assert.ok(calm.every(r => r.code === 202) && busy.some(r => r.code === 429));
  result.independent = {busy: histogram(busy.map(r => r.code)), calm: histogram(calm.map(r => r.code)),
    other: audit(otherBefore, calm), together: reconcile(start, [...requests, ...retried, ...busy, ...calm])};
  result.tick_ms = 20;
  result.disconnected = clients.filter(c => c.closed).length;
}

// Keep sending while redis-cli runs. The interval from OK to PONG measures
// the observed stall independently of the requested CLIENT PAUSE duration.
async function stall(start, offset, duration) {
  await sleep(Math.max(0, start + offset - performance.now()));
  const cli = spawn('docker', ['exec', '-i', '-e', 'REDISCLI_AUTH', redisBox,
    'redis-cli', '--raw'], {env: {...process.env, REDISCLI_AUTH: ONCEWIRE_RATE_REDIS_PASSWORD}});
  const done = once(cli, 'close');
  let lines = '', began, ended;
  cli.stdout.on('data', part => {
    lines += part;
    if (lines.includes('OK\n')) began ??= performance.now();
    if (lines.includes('PONG\n')) ended ??= performance.now();
  });
  cli.stdin.end(`CLIENT PAUSE ${duration} ALL\nPING\n`);
  assert.equal((await done)[0], 0);
  assert.equal(lines.trim(), 'OK\nPONG');
  return {offset_ms: ms(began-start), observed_ms: ms(ended-began)};
}

async function short() {
  const users = await Promise.all(range(60).map(client));
  const topics = await Promise.all(users.map(c => group(c, [])));
  const last = new Map(topics.map(t => [t, 0]));
  result.load = {accounts: users.length, groups: topics.length, rate: 200, interval_ms: 1300};
  result.runs = [];
  // 300 ms is a positive control for a sustained outage.
  for (const duration of [0, 60, 100, 200, 300]) {
    const before = metrics('cluster'), start = performance.now() + 100;
    const row = {requested_ms: duration, begin: now()};
    result.runs.push(row);
    const stalls = duration ? range(4).map(i => stall(start, 600 + i*1300, duration)) : [];
    const jobs = [];
    for (const i of range(1201)) {
      await sleep(Math.max(0, start + i*5 - performance.now()));
      const j = i % users.length;
      jobs.push(send(message(users[j], topics[j])));
    }
    const requests = await Promise.all(jobs);
    row.stalls = await Promise.all(stalls);
    row.stop = now();
    row.reconciliation = reconcile(before, requests);
    row.refused_ms = requests.filter(r => r.code !== 202).map(r => ms(r.start-start));
    assert.ok(requests.every(r => r.code === 202 || r.reason === 'rate_unavailable'));
    if (!duration) assert.equal(row.refused_ms.length, 0);
    // One query per interval, with an independent sequence cursor per topic.
    const filter = topics.map(t => `(m.topic='${t}' AND m.seqid>${last.get(t)})`).join(' OR ');
    const expected = new Map(requests.filter(r => r.code === 202).map(r => [r.m.id, r]));
    const saved = sql(`SELECT m.topic,m.seqid,d.cmid,SHA2(JSON_UNQUOTE(m.content),256),SUBSTRING_INDEX(a.uname,':',-1)
      FROM messages m JOIN auth a ON a.userid=m.\`from\` AND a.scheme='basic'
      JOIN msgdedup d ON d.userid=a.userid AND d.topic=m.topic AND d.seqid=m.seqid
        AND d.cmid=JSON_UNQUOTE(JSON_EXTRACT(m.head,'$."x-im-cmid"'))
      WHERE ${filter} ORDER BY m.topic,m.seqid`).split('\n').filter(Boolean);
    for (const line of saved) {
      const [t, seq, id, hash, login] = line.split('\t'), r = expected.get(id);
      assert.ok(r && r.m.topic === t && +seq === r.seq && +seq === last.get(t)+1 &&
        r.m.sender.secret.split(':')[0] === login && digest(r.m.body) === hash);
      last.set(t, +seq);
      expected.delete(id);
    }
    assert.equal(expected.size, 0);
    row.checked = saved.length;
  }
}

async function pause() {
  const users = await Promise.all(range(18).map(client));
  const topic = await group(users[0], users.slice(1));
  const initial = await Promise.all(users.map(c => send(message(c, topic))));
  assert.ok(initial.every(r => r.code === 202));
  const before = snapshot(topic), start = metrics('cluster'), pending = users.map(c => message(c, topic));
  const attempts = [], accepted = [];
  let resumed;
  docker('pause', redisBox);
  const began = performance.now();
  result.paused = now();
  try {
    const jobs = pending.map(async m => {
      for (;;) {
        const r = await send(m);
        attempts.push(r);
        if (r.code === 202) return accepted.push(r);
        assert.equal(r.reason, 'rate_unavailable');
        assert.ok(r.start-began < 40000);
        await sleep(r.retry);
      }
    });
    await sleep(2500);
    const reads = await Promise.all(users.map(async c => {
      const at = performance.now();
      await history(c, topic, before.last);
      c.note(topic, 'read', before.last);
      return ms(performance.now()-at);
    }));
    result.history = {ok: reads.length, p95_ms: quantile(reads, .95)};
    result.during = audit(before, attempts);
    assert.equal(result.during.rows, 0);
    await sleep(Math.max(0, began + 30000 - performance.now()));
    docker('unpause', redisBox);
    resumed = performance.now();
    result.resumed = now();
    await Promise.all(jobs);
  } finally {
    if (!resumed) docker('unpause', redisBox);
  }
  assert.equal(accepted.length, users.length);
  assert.ok(accepted.every(r => !r.duplicate));
  const repeat = await send(accepted[0].m);
  assert.ok(repeat.duplicate && repeat.seq === accepted[0].seq);
  result.db = audit(before, [...attempts, repeat]);
  result.reconciliation = reconcile(start, [...attempts, repeat]);
  result.pause_ms = ms(resumed-began);
  result.recovery_ms = accepted.map(r => ms(r.start+r.took-resumed)).sort((a,b) => a-b);
  result.by_second = histogram(attempts.map(r => Math.floor((r.start-resumed)/1000)));
  result.actions = attempts.map(r => [ms(r.start-began), r.code, r.retry || 0, r.took]);
  result.affected = new Set(attempts.filter(r=>r.code===503).map(r=>r.m.sender)).size;
  assert.equal(result.affected, users.length);
}

function redisPeak() {
  const pid = docker('inspect', '-f', '{{.State.Pid}}', redisBox);
  return +readFileSync(`/proc/${pid}/status`, 'utf8').match(/VmHWM:\s+(\d+)/)[1];
}

async function restart() {
  const users = await Promise.all(nodes.map(client));
  const topic = await group(users[0], users.slice(1));
  result.runs = [];
  for (const lose of [false, true]) {
    await sleep(3200);
    const before = snapshot(topic), start = metrics('cluster'), out = {lost: lose};
    const first = clock();
    const fill = await Promise.all(users.flatMap(c => range(30).map(() => send(message(c, topic)))));
    assert.ok(fill.every(r => r.code === 202));
    const keys = users.map(key);
    out.full_before = redis('MGET', ...keys).split('\n').map(Number);
    assert.ok(out.full_before.every(v => v >= first+3000000));
    out.rss_before_kib = redisPeak();
    const messages = users.map(c => message(c, topic));
    out.stopping = now();
    const stop = performance.now();
    docker('stop', '--time', '4', redisBox);
    const during = await Promise.all(messages.map(send));
    assert.ok(during.every(r => r.reason === 'rate_unavailable'));
    await Promise.all(users.map(c => history(c, topic, before.last+1)));
    if (lose) {
      // Only the purpose-built Redis volume of this run. MySQL stays up.
      assert.equal(docker('volume', 'inspect', '-f', '{{index .Labels "com.docker.compose.project"}}',
        PROJECT + '_quota-data'), PROJECT);
      docker('rm', redisBox);
      docker('volume', 'rm', PROJECT + '_quota-data');
      compose('cluster', 'up', '-d', '--no-deps', 'redis');
    } else docker('start', redisBox);
    await until(() => {
      try { return redis('PING') === 'PONG'; } catch { return false; }
    });
    const ready = performance.now();
    out.ready = now();
    out.outage_ms = ms(ready-stop);
    const values = redis('MGET', ...keys);
    out.full_after = values ? values.split('\n').map(Number) : [];
    assert.deepEqual(out.full_after, lose ? [] : out.full_before);
    // One retry loop per account. Count the following deliberate burst separately.
    const all = [...fill, ...during];
    const recovered = await Promise.all(messages.map(async m => {
      for (const i of range(10)) {
        const r = await send(m);
        all.push(r);
        if (r.code === 202) return ms(performance.now()-ready);
        assert.equal(r.reason, 'rate_unavailable');
        await sleep(150);
      }
      throw new Error("restart did not recover");
    }));
    const surge = await Promise.all(users.flatMap(c => range(45).map(() => send(message(c, topic)))));
    const last = clock();
    all.push(...surge);
    out.recovery_ms = recovered;
    out.recovery_attempts = all.length - surge.length - fill.length - during.length;
    out.surge = histogram(surge.map(r => r.code));
    out.bounds = users.map(c => {
      const accepted = all.filter(r => r.code===202 && r.m.sender===c).length;
      const bound = 30 + Math.floor((last-first)/1e5);
      assert.ok(accepted <= bound + (lose ? 30 : 0));
      return {accepted, first, last, bound, excess: Math.max(0, accepted-bound)};
    });
    out.history = users.length;
    out.reconciliation = reconcile(start, all);
    out.db = audit(before, all);
    result.runs.push(out);
  }
}

async function mixed() {
  const owners = await Promise.all(nodes.map(client));
  const topic = await group(owners[0], owners.slice(1));
  assert.equal((await send(message(owners[0], topic))).code, 202);
  const master = nodes.find(n => docker('exec', PROJECT+'-tinode-'+n+'-1', 'wget', '-qO-',
    'http://127.0.0.1:6061/metrics').includes('tinode_publish_stage_seconds_count{stage="topic_queue"} 1\n'));
  assert.ok(master !== undefined);
  const members = await Promise.all(range(10).map(() => client(master)));
  for (const m of members) {
    assert.ok((await owners[0].req('set', {topic, sub: {user: m.uid, mode: 'JRWPS'}})).code < 300);
    assert.ok((await m.sub(topic)).code < 300);
  }
  const before = snapshot(topic), start = metrics('cluster');
  // 2 blocks a single insert long enough to fill the 192-slot queue. The
  // next transaction then holds eight messages long enough to raise overload.
  sql('CREATE TRIGGER mixed_delay BEFORE INSERT ON messages FOR EACH ROW DO SLEEP(IF(NEW.seqid=2,0.5,IF(NEW.seqid=3,4.5,0)))');
  try {
    const first = send(message(owners[master], topic));
    await sleep(65);
    const pending = members.flatMap(c => range(42).map(() => send(message(c, topic))));
    await sleep(850);
    docker('pause', redisBox);
    let interrupted;
    try {
      interrupted = await Promise.all(owners.map(c => send(message(c, topic))));
    } finally { docker('unpause', redisBox); }
    const all = [await first, ...await Promise.all(pending), ...interrupted];
    result.reconciliation = reconcile(start, all);
    result.master = master;
    result.db = audit(before, all);
    for (const reason of ['queue_full', 'overload', 'rate', 'rate_unavailable']) {
      assert.ok(result.reconciliation.server[reason] > 0, 'missing ' + reason);
    }
  } finally { sql('DROP TRIGGER IF EXISTS mixed_delay'); }
}

async function errors() {
  const c = await client(0), topic = await group(c, []), all = [];
  const before = snapshot(topic), start = metrics('cluster');
  const attempt = async (label, code) => {
    const r = await send(message(c, topic));
    all.push(r);
    result[label] = [r.code, r.reason];
    assert.equal(r.code, code);
    if (code === 503) assert.equal(r.reason, 'rate_unavailable');
  };
  await attempt('initial', 202);
  assert.equal(redis('SCRIPT', 'FLUSH'), 'OK');
  await attempt('noscript', 202);
  assert.equal(redis('SET', key(c), 'invalid', 'PX', '3000'), 'OK');
  await attempt('malformed', 503);
  redis('DEL', key(c));
  await attempt('reset', 202);
  const memory = redis('CONFIG', 'GET', 'maxmemory').split('\n')[1];
  try {
    assert.equal(redis('CONFIG', 'SET', 'maxmemory', '1'), 'OK');
    await attempt('oom', 503);
  } finally {
    assert.equal(redis('CONFIG', 'SET', 'maxmemory', memory), 'OK');
  }
  await attempt('write_again', 202);
  try {
    assert.equal(redis('REPLICAOF', '127.0.0.1', '6595'), 'OK');
    await attempt('readonly', 503);
  } finally { assert.equal(redis('REPLICAOF', 'NO', 'ONE'), 'OK'); }
  await attempt('primary', 202);
  result.db = audit(before, all);
  result.reconciliation = reconcile(start, all);
}

async function memory() {
  // Copy a real production key/value shape. Fixed length, decimal full time,
  // identical expiry index. Include hash table growth in the bulk delta.
  const c = await client(1), topic = await group(c, []);
  assert.equal((await send(message(c, topic))).code, 202);
  result.single = +redis('MEMORY', 'USAGE', key(c));
  result.length = +redis('STRLEN', key(c));
  result.key_length = key(c).length;
  assert.ok(result.single && result.length === 16 && result.key_length === 27);
  await sleep(3500);
  const used = () => +redis('INFO', 'memory').match(/used_memory:(\d+)/)[1];
  const size = () => +redis('DBSIZE');
  const populate = `local t=redis.call("TIME")
    local v=string.format("%.0f",t[1]*1000000+t[2]+3000000)
    for i=1,tonumber(ARGV[1]) do
      redis.call("SET",string.format("oncewire:pub:v1:%011d",i),v,"PX",3001)
    end
    return redis.call("DBSIZE")`;
  redis('EVAL', populate, '0', '0');
  assert.equal(size(), 0);
  result.before = used();
  result.active = +redis('EVAL', populate, '0', '10000');
  assert.equal(result.active, 10000);
  result.during = used();
  result.bytes_per_account = ms((result.during-result.before)/result.active);
  const begin = performance.now();
  await until(() => !size(), 8000);
  result.expired_ms = ms(performance.now()-begin);
  result.after = used();
  result.remaining = size();
  result.evicted = +redis('INFO', 'stats').match(/evicted_keys:(\d+)/)[1];
  assert.equal(result.evicted, 0);
}

function browserMemory() {
  const pids = new Set([process.pid]), rows = [];
  for (const line of execFileSync('ps', ['-eo', 'pid=,ppid=,comm='], {encoding:'utf8'}).trim().split('\n')) {
    const [pid, ppid, name] = line.trim().split(/\s+/);
    if (!pids.has(+ppid) || name === 'ps') continue;
    pids.add(+pid);
    try {
      const kib = +readFileSync('/proc/'+pid+'/status', 'utf8').match(/VmHWM:\s+(\d+)/)[1];
      rows.push({name, kib});
    } catch {}
  }
  return rows;
}

async function browser() {
  const {chromium} = await import('playwright');
  // Contact titles are truncated at 30 characters in the web client.
  const owner = await client(0), title = cmid().slice(0, 12), topic = await group(owner, [], title);
  const before = snapshot(topic);
  const browser = await chromium.launch({headless:true});
  let paused = false;
  try {
    const page = await browser.newPage({viewport:{width:1280, height:800}, locale:'zh-CN'});
    page.setDefaultTimeout(12000);
    const drafts = range(4).map(() => message(owner, topic)), ids = new Map(), attempts = [], replies = [];
    Object.assign(result, {attempts, replies, browser: browser.version()});
    let closes = 0;
    page.on('websocket', ws => {
      if (!ws.url().includes('/v0/channels')) return;
      ws.on('close', () => closes++);
      ws.on('framesent', ({payload}) => {
        const pub = JSON.parse(payload).pub;
        if (pub?.topic !== topic) return;
        const i = drafts.findIndex(m => m.body === pub.content);
        const id = pub.head[CMID];
        if (i < 0 || !id) throw new Error('unexpected browser draft');
        if (attempts.includes(i)) assert.equal(id, drafts[i].id);
        drafts[i].id = id;
        ids.set(pub.id, i);
        attempts.push(i);
      });
      ws.on('framereceived', ({payload}) => {
        const ctrl = JSON.parse(payload).ctrl;
        if (!ctrl || !ids.has(ctrl.id)) return;
        replies.push({index: ids.get(ctrl.id), at: now(), code: ctrl.code, what: ctrl.params?.what,
          seq: ctrl.params?.seq, retry: ctrl.params?.retry_after});
      });
    });
    await page.goto(base(0));
    const [name, password] = owner.secret.split(':');
    await page.fill('#inputLogin', name);
    await page.fill('input[type="password"]', password);
    await page.click('button[type="submit"]');
    await page.locator('#sidepanel [data-testid="contact"]', {hasText:title}).first().click();
    const input = page.locator('#send-message-input');
    const type = async i => {
      await input.fill(drafts[i].body);
      await input.press('Enter');
      // The composer ignores Enter while the previous IndexedDB write is in flight.
      await until(async () => (await input.inputValue()) === '');
      await page.locator('[data-testid="msg"]', {hasText:drafts[i].body}).waitFor();
    };
    await type(0);
    await until(() => replies.some(r => r.code === 202));
    docker('pause', redisBox);
    paused = true;
    const begin = performance.now();
    result.paused = now();
    await type(1);
    await until(() => replies.some(r => r.what === 'rate_unavailable'));
    await type(2);
    await type(3);
    await sleep(Math.max(0, begin+30000-performance.now()));
    assert.ok(attempts.slice(1).every(i => i===1));
    docker('unpause', redisBox);
    paused = false;
    result.resumed = now();
    const recover = performance.now();
    await until(() => replies.filter(r => r.code===202).length === drafts.length, 12000);
    result.recovery_ms = ms(performance.now()-recover);
    const ok = replies.filter(r => r.code===202);
    assert.deepEqual(ok.map(r=>r.index), [0,1,2,3]);
    assert.ok(replies.every(r=>r.code===202 || r.what==='rate_unavailable'));
    assert.equal(closes, 0);
    for (const m of drafts) {
      const bubble = page.locator('[data-testid="msg"]', {hasText:m.body});
      await bubble.waitFor();
      assert.equal(await bubble.count(), 1);
    }
    result.db = audit(before, ok.map(r => ({m: drafts[r.index], code:r.code, seq:r.seq})));
    result.closes = closes;
  } finally {
    result.browser_rss_kib = browserMemory();
    if (paused) docker('unpause', redisBox);
    await browser.close();
  }
}

const tests = {quota, short, pause, restart, mixed, browser, memory, errors};
const which = process.argv[2];
try {
  for (const n of nodes) assert.equal((await (await fetch(base(n)+'/build-id.txt')).text()).trim(), EXPECTED_BUILD);
  if (shared) assert.equal(redis('PING'), 'PONG');
  else assert.equal(which, 'quota');
  await tests[which]();
  result.disconnected = clients.filter(c => c.closed).length;
  assert.equal(result.disconnected, 0);
} catch (err) {
  // No payload, login credentials, or stack paths in the evidence.
  result.issues = [err.name, err.stack?.match(/global-rate\.mjs:(\d+)/)?.[1]];
  console.error('failed', which, result.issues);
} finally {
  clients.forEach(c=>c.close());
  console.log(JSON.stringify(result));
}
