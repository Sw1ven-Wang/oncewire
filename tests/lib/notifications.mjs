// Helpers for isolated MySQL / Kafka projects only.
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {signup, sql, CMID, cmid, quantile, sleep, until} from './tn.mjs';

export const {PROJECT, PORT0} = process.env;
assert.match(PROJECT, /^im-dev-s2-[a-z0-9]+$/);
assert.ok(+PORT0 >= 6501 && +PORT0 <= 6597);
export const base = (i) => 'http://127.0.0.1:' + (+PORT0 + (i % 3));
export const box = (service) => PROJECT + '-' + service + '-1';
export const docker = (...args) =>
  execFileSync('docker', args, {encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], maxBuffer: 64 << 20}).trim();
export const fixture = (path) => docker('exec', box('receiver'), 'wget', '-qO-', 'http://127.0.0.1:6062/' + path);
export const mode = (v) => fixture('mode/' + v);
export const observations = () => JSON.parse(fixture('records')) || [];
export const now = () => new Date().toISOString();
export const sha = (v) => createHash('sha256').update(v).digest('hex');
export const round = (v) => Math.round(v * 1000) / 1000;
export const hist = (arr) => arr.reduce((m, k) => ((m[k] = 1 + (m[k] || 0)), m), {});
export function latency(times) {
  const out = {};
  for (const q of [50, 95, 99, 100]) out['p' + q] = times.length ? round(quantile(times, q / 100)) : null;
  for (const n of [20, 50, 100, 200, 500, 1000]) out['over' + n] = times.filter((t) => t > n).length;
  return out;
}
export function account(c) {
  const user = c.secret.split(':')[0];
  assert.match(user, /^qa[a-f0-9]+$/);
  const id = sql("SELECT userid FROM auth WHERE uname LIKE '%:" + user + "' AND scheme='basic'");
  assert.match(id, /^-?\d+$/);
  return id;
}
export function device(id, count = 1) {
  for (let i = 0; i < count; i++)
    sql(
      'INSERT INTO devices(userid,hash,deviceid,platform,lastseen,lang) VALUES(' +
        id +
        ",LEFT(REPLACE(UUID(),'-',''),16),UUID(),'web',UTC_TIMESTAMP(),'zh')"
    );
}
export async function pair({index = 0, online = false, sender = 0, recipient = 1} = {}) {
  const [a, b] = await Promise.all([signup(base(index)), signup(base(index + 1))]);
  assert.ok((await a.sub(b.uid)).code < 300);
  assert.ok((await b.sub(a.uid)).code < 300);
  const from = account(a),
    to = account(b);
  const [topic, instance] =
    sql(`SELECT t.name,CONCAT(t.id,'-',TIMESTAMPDIFF(MICROSECOND,'1970-01-01',t.createdat) DIV 1000)
 FROM topics t JOIN subscriptions a ON t.name=a.topic JOIN subscriptions b ON t.name=b.topic
 WHERE a.userid=${from} AND b.userid=${to} AND LEFT(t.name,3)='p2p'`).split('\t');
  assert.match(instance, /^\d+-\d+$/);
  assert.match(topic, /^p2p[\w-]{22}$/);
  device(from, sender);
  device(to, recipient);
  if (!online) assert.ok((await b.leave(a.uid)).code < 300);
  return {
    a,
    b,
    from,
    to,
    topic,
    instance,
    requests: [],
    close() {
      a.close();
      b.close();
    },
  };
}
export async function send(p, id = cmid(), body = 'x'.repeat(200), head = {}) {
  const t = performance.now();
  let ctrl;
  try {
    ctrl = await p.a.req('pub', {topic: p.b.uid, content: body, head: {[CMID]: id, ...head}}, 15000);
  } catch {
    ctrl = {code: 0};
  }
  const r = {
    seq: ctrl.params?.seq,
    dup: !!ctrl.params?.dup,
    code: ctrl.code,
    id,
    digest: sha(body),
    took: round(performance.now() - t),
  };
  p.requests.push(r);
  return r;
}
export function acks(requests) {
  return {
    ack_ms: latency(requests.filter((r) => r.code === 202).map((r) => r.took)),
    codes: hist(requests.map((r) => r.code)),
    rejected: requests.filter((r) => r.code && r.code !== 202).length,
    unknown: requests.filter((r) => !r.code).length,
  };
}
export function audit(p, route = 1) {
  const confirmed = p.requests.filter((r) => r.code === 202 && !r.dup);
  const rows =
    sql(`SELECT m.seqid,d.cmid,SHA2(JSON_UNQUOTE(m.content),256),m.notifyroute,IFNULL(o.instance,'-'),m.\`from\`
 FROM messages m JOIN msgdedup d ON d.topic=m.topic AND d.seqid=m.seqid AND d.userid=m.\`from\` AND d.cmid=JSON_UNQUOTE(m.head->'$."x-im-cmid"')
 LEFT JOIN notify_outbox o ON o.msgid=m.id AND o.seqid=m.seqid AND o.topic=m.topic AND o.sender=m.\`from\` AND o.recipient=${p.to}
 WHERE m.topic='${p.topic}' ORDER BY m.seqid`)
      .split('\n')
      .filter(Boolean);
  assert.equal(rows.length, confirmed.length);
  const bySeq = new Map(confirmed.map((r) => [r.seq, r]));
  for (const line of rows) {
    const [seq, id, digest, source, instance, from] = line.split('\t'),
      r = bySeq.get(+seq);
    assert.ok(
      r &&
        id === r.id &&
        digest === r.digest &&
        from === p.from &&
        +source === route &&
        instance === (route === 1 ? p.instance : '-'),
      'message identity or route mismatch'
    );
  }
  return {verified: rows.length, ...acks(p.requests)};
}
// One event can fan out. Acceptance wins, then pending, failed, skipped.
export function snapshot(instance) {
  assert.match(instance, /^\d+-\d+$/);
  const fields = [
    'events',
    'unpublished',
    'unplanned',
    'open',
    'oldest_ms',
    'accepted',
    'pending',
    'failed',
    'skipped',
    'tasks',
    'accepted_tasks',
    'retry_tasks',
    'failed_tasks',
    'skipped_tasks',
    'attempts',
  ];
  const row =
    sql(`SELECT COUNT(*),COALESCE(SUM(unpublished),0),COALESCE(SUM(unplanned),0),COALESCE(SUM(open),0),COALESCE(MAX(age),0),
 SUM(accepted>0),SUM(accepted=0 AND open),SUM(accepted=0 AND NOT open AND failed>0),SUM(accepted=0 AND NOT open AND failed=0),
 SUM(tasks),SUM(accepted),SUM(retry_count),SUM(failed),SUM(skipped),SUM(attempts)
 FROM (SELECT o.msgid,o.publishedat IS NULL AND o.canceled=0 AS unpublished,o.plannedat IS NULL AS unplanned,
 o.purgeat IS NULL AS open,IF(o.purgeat IS NULL,TIMESTAMPDIFF(MICROSECOND,o.createdat,UTC_TIMESTAMP(3)) DIV 1000,0) AS age,
 COUNT(q.device) AS tasks,COALESCE(SUM(q.state='accepted'),0) AS accepted,COALESCE(SUM(q.state='retry'),0) AS retry_count,
 COALESCE(SUM(q.state='failed'),0) AS failed,COALESCE(SUM(q.state='skipped'),0) AS skipped,COALESCE(SUM(q.attempts),0) AS attempts
 FROM notify_outbox o LEFT JOIN notify_tasks q ON q.msgid=o.msgid WHERE o.instance='${instance}' GROUP BY o.msgid) f`);
  const data = Object.fromEntries(row.split('\t').map((v, i) => [fields[i], +v || 0]));
  assert.equal(data.events, data.accepted + data.pending + data.failed + data.skipped);
  return data;
}
export async function settled(p, n, ms = 30000) {
  return until(
    () => {
      const s = snapshot(p.instance);
      return s.events === n && !s.open && !s.unpublished && s;
    },
    ms,
    'notification settlement'
  );
}
