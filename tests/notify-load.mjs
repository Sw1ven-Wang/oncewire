// Open-loop private traffic. Reuse the same accounts, instances and 200-byte body.
import assert from 'node:assert/strict';
import {readFileSync, writeFileSync, existsSync} from 'node:fs';
import {Client, sql, until, sleep} from './lib/tn.mjs';
import {base, box, mode, device, pair, send, acks, round, now, docker, observations, latency} from './lib/notifications.mjs';

const [which, rateArg, timeArg, delayArg] = process.argv.slice(2);
const rate = +rateArg,
  seconds = +timeArg,
  cohort = process.env.NOTIFY_COHORT;
const body = 'x'.repeat(200),
  pairs = [];
const counters = () =>
  Object.fromEntries(
    sql(
      "SHOW GLOBAL STATUS WHERE Variable_name IN ('Com_select','Com_insert','Com_update','Com_commit','Com_begin','Com_rollback','Com_delete','Questions','Com_stmt_prepare','Com_stmt_execute')"
    )
      .split('\n')
      .map((x) => x.split('\t'))
  );
// Count read-write commits including autocommit statements. Keep this
// separate from SQL per ack, which covers only the steady-state interval.
function windowCounters() {
  const rows = sql(`SHOW GLOBAL STATUS WHERE Variable_name IN
    ('Com_commit','Innodb_data_fsyncs','Innodb_row_lock_time','Innodb_row_lock_time_max','Innodb_row_lock_waits');
    SELECT name,count FROM information_schema.innodb_metrics WHERE name='trx_rw_commits' AND status='enabled';
    SELECT 'flush',@@innodb_flush_log_at_trx_commit`);
  const c = Object.fromEntries(rows.split('\n').map((x) => x.split('\t')));
  assert.ok(c.trx_rw_commits && c.flush === '1');
  return c;
}
const mark = () => +sql('SELECT COALESCE(MAX(id),0) FROM messages');
const later = (ms) => new Promise((r) => setTimeout(r, ms));
const enabled = process.env.ONCEWIRE_NOTIFY_MODE !== 'off';

async function setup() {
  if (!existsSync(cohort)) {
    const list = [];
    for (let i = 0; i < 18; i++) {
      const p = await pair({index: i, recipient: 0});
      list.push({secret: p.a.secret, from: p.from, to: p.to, topic: p.topic, instance: p.instance, peer: p.b.uid});
      p.close();
    }
    writeFileSync(cohort, JSON.stringify(list), {mode: 0o600});
    await sleep(500);
  }
  for (const [i, item] of JSON.parse(readFileSync(cohort)).entries()) {
    const a = new Client(base(i));
    await a.connect();
    await a.login(...item.secret.split(':'));
    const r = await a.sub(item.peer);
    assert.ok(r.code < 300 && r.params.instance === item.instance);
    pairs.push({...item, a, b: {uid: item.peer}, requests: []});
  }
  const targets = pairs.map((p) => p.to).join(',');
  sql(`DELETE FROM devices WHERE userid IN (${targets});
 UPDATE subscriptions s JOIN topics t ON s.topic=t.name SET s.readseqid=t.seqid,s.recvseqid=t.seqid WHERE s.userid IN (${targets})`);
  if (which !== 'empty' && which !== 'backlog' && which !== 'catchup') for (const p of pairs) device(p.to);
  mode('clear');
}
async function emit(n, rate) {
  const t0 = performance.now();
  const work = [];
  for (let i = 0; i < n; i++) {
    const wait = t0 + (1000 * i) / rate - performance.now();
    if (wait > 0.5) await later(wait);
    work.push(send(pairs[i % pairs.length], undefined, body));
  }
  const requests = await Promise.all(work);
  const elapsed = performance.now() - t0;
  return {
    requests,
    ...acks(requests),
    elapsed_ms: round(elapsed),
    throughput: round((1000 * requests.filter((r) => r.code === 202).length) / elapsed),
  };
}
function audit(start, out) {
  const rows =
    sql(`SELECT m.topic,m.seqid,m.\`from\`,d.cmid,SHA2(JSON_UNQUOTE(m.content),256),m.notifyroute,IFNULL(o.instance,'-'),CONCAT(t.id,'-',TIMESTAMPDIFF(MICROSECOND,'1970-01-01',t.createdat) DIV 1000)
 FROM messages m JOIN topics t ON t.name=m.topic JOIN msgdedup d ON d.topic=m.topic AND d.userid=m.\`from\` AND d.cmid=JSON_UNQUOTE(m.head->'$."x-im-cmid"') AND d.seqid=m.seqid
 LEFT JOIN notify_outbox o ON o.msgid=m.id AND o.seqid=m.seqid AND o.topic=m.topic AND o.sender=m.\`from\` WHERE m.id>${start}`)
      .split('\n')
      .filter(Boolean);
  const expected = new Map();
  for (const p of pairs) for (const m of p.requests) if (m.code === 202) expected.set(m.id, {p, m});
  let bad = 0;
  for (const line of rows) {
    const [topic, seq, from, id, digest, route, instance, current] = line.split('\t');
    const {p, m} = expected.get(id) || {};
    if (
      !m ||
      topic !== p.topic ||
      +seq !== m.seq ||
      from !== p.from ||
      m.digest !== digest ||
      +route !== +enabled ||
      instance !== (enabled ? p.instance : '-') ||
      current !== p.instance
    )
      bad++;
    expected.delete(id);
  }
  out.checked = rows.length;
  out.mismatches = bad + expected.size;
  assert.equal(out.mismatches, 0);
}
async function seed() {
  const pieces = [];
  for (let i = 0; i < 6; i++) {
    const p = await pair({recipient: 0}),
      n = i === 5 ? 16670 : 16666;
    p.close();
    // Use a dedicated set of private rooms, never the foreground cohort.
    sql(`SET SESSION cte_max_recursion_depth=20000;
 START TRANSACTION;
 UPDATE topics SET seqid=${n} WHERE name='${p.topic}';
 INSERT INTO messages(createdat,updatedat,seqid,topic,\`from\`,content,notifyroute)
 WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<${n})
 SELECT UTC_TIMESTAMP(3),UTC_TIMESTAMP(3),i,'${p.topic}',${p.from},JSON_QUOTE(REPEAT('x',200)),1 FROM seq ORDER BY i;
 INSERT INTO notify_outbox(msgid,instance,seqid,topic,sender,recipient,online,shard,createdat,expiresat)
 SELECT id,'${p.instance}',seqid,topic,${p.from},${p.to},0,MOD(CRC32('${p.instance}'),6),createdat,createdat+INTERVAL 6 HOUR FROM messages WHERE topic='${p.topic}' ORDER BY seqid;
 COMMIT;`);
    pieces.push(n);
  }
  const n = +sql('SELECT COUNT(*) FROM notify_outbox WHERE publishedat IS NULL');
  assert.equal(n, 100000);
  console.log(JSON.stringify({case: 'seed', pieces, n}));
}
function headSamples() {
  const buckets = {};
  for (let i = 0; i < 3; i++) {
    const metrics = docker('exec', box('tinode-' + i), 'wget', '-qO-', 'http://127.0.0.1:6061/metrics');
    for (const [, le, n] of metrics.matchAll(/^tinode_notify_claim_seconds_bucket\{le="([^"]+)"\} (\d+)$/gm))
      buckets[le] = (buckets[le] || 0) + Number(n);
  }
  return buckets;
}
function queryTiming() {
  const times = [];
  for (const [shard] of sql('SELECT DISTINCT shard FROM notify_outbox WHERE publishedat IS NULL')
    .split('\n')
    .filter(Boolean)
    .map((s) => [+s])) {
    const stmt = `SET @s=UTC_TIMESTAMP(6);SELECT COUNT(*) INTO @n FROM (SELECT msgid,instance,seqid FROM notify_outbox FORCE INDEX(pending)
 WHERE shard=${shard} AND canceled=0 AND publishedat IS NULL AND EXISTS(SELECT 1 FROM kvmeta WHERE \`key\`='notify:v1:lease:${shard}' AND createdat>UTC_TIMESTAMP(3)) ORDER BY msgid LIMIT 128) a;
 SELECT @n,TIMESTAMPDIFF(MICROSECOND,@s,UTC_TIMESTAMP(6));`;
    for (const row of sql(stmt.repeat(50)).split('\n')) {
      const [n, us] = row.split('\t').map(Number);
      if (n > 0) times.push(us);
    }
  }
  times.sort((a, b) => a - b);
  return {
    n: times.length,
    p50: times[Math.floor(times.length * 0.5)],
    p95: times[Math.floor(times.length * 0.95)],
    p99: times[Math.floor(times.length * 0.99)],
    max: times.at(-1),
  };
}
async function load() {
  await setup();
  const out = {case: which, started: now(), pairs: pairs.length, rate, seconds, bytes: 200, warm_seconds: 2};
  if (which === 'backlog') out.query_us = queryTiming();
  if (which === 'catchup') {
    out.resumed = Date.now();
    docker('unpause', box('kafka'));
  }
  const whole = ['on', 'off', 'empty'].includes(which);
  const first = whole && windowCounters();
  const warm = await emit(2 * rate, rate);
  for (const p of pairs) p.requests = [];
  const start = mark();
  const pending = () =>
    +sql('SELECT COUNT(*) FROM notify_outbox WHERE purgeat IS NULL OR publishedat IS NULL AND canceled=0');
  out.before = pending();
  const initialHeads = ['backlog', 'catchup'].includes(which) ? headSamples() : null;
  const a = counters();
  const m = await emit(rate * seconds, rate);
  const b = counters();
  if (initialHeads) {
    const after = headSamples();
    out.head_latency_seconds = Object.fromEntries(Object.entries(after).map(([le, n]) => [le, n - initialHeads[le]]));
    assert.ok(out.head_latency_seconds['+Inf'] > 0, 'missing relay samples');
  }
  out.after = pending();
  const n = m.requests.filter((r) => r.code === 202).length;
  out.requests = m.requests.length;
  delete m.requests;
  Object.assign(out, m);
  out.sql = Object.fromEntries(Object.entries(b).map(([k, v]) => [k, v - a[k]]));
  out.sql_per_ack = round(
    ['Com_select', 'Com_update', 'Com_delete', 'Com_insert'].reduce((s, k) => s + out.sql[k], 0) / n
  );
  audit(start, out);
  if (enabled && which !== 'backlog') {
    await until(() => pending() === 0, 360000, 'drain');
    out.drained = now();
    if (out.resumed) {
      out.catchup_ms = Date.now() - out.resumed;
      out.all_no_device = +sql(
        "SELECT COUNT(*) FROM notify_outbox WHERE reason='no_device' AND publishedat IS NOT NULL"
      );
      assert.equal(out.all_no_device, 100000 + 2 * rate * (seconds + 2));
    }
    out.settled = sql(
      `SELECT IFNULL(NULLIF(o.reason,''),q.state),COUNT(*) FROM notify_outbox o LEFT JOIN notify_tasks q USING(msgid) WHERE o.msgid>${start} GROUP BY 1`
    );
  }
  if (whole) {
    const end = windowCounters();
    out.window = {
      warm: warm.codes,
      confirmed: (warm.codes[202] || 0) + n,
      ...Object.fromEntries(Object.entries(end).map(([k, v]) =>
        [k, k === 'flush' || k.endsWith('_max') ? +v : v - first[k]])),
    };
    out.window.extra_commits_per_ack = round(out.window.trx_rw_commits / out.window.confirmed - 1);
  }
  for (const p of pairs) p.a.close();
  console.log(JSON.stringify(out));
}
// Paused consumption builds the same 1200-message backlog for each limit.
// Measure the receiver's first request through its last successful response.
async function throughput() {
  await setup();
  const metrics = docker('exec', box('notify'), 'wget', '-qO-', 'http://127.0.0.1:6061/metrics');
  const concurrency = +metrics.match(/^tinode_notify\{kind="send_concurrency"\} (\d+)$/m)[1];
  if (process.env.ONCEWIRE_NOTIFY_CONCURRENCY) assert.equal(concurrency, +process.env.ONCEWIRE_NOTIFY_CONCURRENCY);
  const out = {started: now(), pairs: pairs.length, rate, seconds, bytes: 200, concurrency, delay_ms: +delayArg};
  const queued = which === 'queued';
  const start = mark();
  const response = 'delay-' + delayArg + 'ms';
  mode(response);
  if (queued) docker('pause', box('notify'));
  const n = rate * seconds;
  try {
    const {requests, ...online} = await emit(n, rate);
    out.ack_end = Date.now();
    Object.assign(out, online);
    assert.equal(requests.filter((r) => r.code === 202).length, n);
    audit(start, out);
    if (queued) {
      await until(() => +sql(`SELECT COUNT(*) FROM notify_outbox WHERE msgid>${start} AND publishedat IS NOT NULL`) === n,
        60000, 'published');
    }
  } finally {
    if (queued) docker('unpause', box('notify'));
  }
  await until(() => +sql(`SELECT COUNT(*) FROM notify_tasks WHERE msgid>${start} AND state='accepted'`) === n,
    90000, 'accounted');
  const seen = observations().filter((r) => r.result === response);
  out.unique = new Set(seen.map((r) => r.event)).size;
  assert.equal(out.unique, n);
  assert.equal(seen.length, n);
  out.first_request = Math.min(...seen.map((r) => r.at));
  out.last_response = Math.max(...seen.map((r) => r.accepted_at));
  out.unaccepted_at_ack_end = seen.filter((r) => r.accepted_at > out.ack_end).length;
  out.accepted_per_second = round((1000 * n) / (out.last_response - out.first_request));
  out.service_ms = latency(seen.map((r) => r.accepted_at - r.at));
  out.drained = now();
  for (const p of pairs) p.a.close();
  console.log(JSON.stringify(out));
}
if (which === 'seed') await seed();
else if (which === 'queued' || which === 'live') await throughput();
else await load();
