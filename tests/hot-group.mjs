// 由 bench/hot_faults.py 启动。只在本轮新建的隔离项目使用触发器和暂停数据库。
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {CMID, cmid, signup, group, metrics, sleep, sql, until} from './lib/tn.mjs';

const [mode, scenario, sizeArg] = process.argv.slice(2), size = Number(sizeArg);
const {PROJECT, HTTP_PORT, PORT0, EXPECTED_BUILD} = process.env;
assert.match(PROJECT, /^im-dev-hot-fault-[a-f0-9]{12}$/);
assert.match(EXPECTED_BUILD, /^im-[a-f0-9]{40}-fault$/);
assert.ok(['mod', 'cluster'].includes(mode));
const db = PROJECT + '-db-1';
const users = [], result = {}, now = () => new Date().toISOString();
const docker = action => execFileSync('docker', [action, db], {stdio: 'ignore'});
const digest = body => createHash('sha256').update(body).digest('hex');
const range = n => Array.from({length: n}, (_, i) => i + 1);
const live = (c, topic) => c.data.filter(d => d.topic === topic);
const bucket = n => `message_batch_size_bucket{le="${n}"}`;
const batchCount = (before, after, n) =>
  after[bucket(n)] - before[bucket(n)] - (n === 1 ? 0 : after[bucket(n - 1)] - before[bucket(n - 1)]);
const guard = 'publish_503_total{reason="overload"}';

async function account(node) {
  const port = mode === 'cluster' ? Number(PORT0) + node : Number(HTTP_PORT);
  assert.ok(port >= 6500 && port <= 6599);
  const base = 'http://127.0.0.1:' + port;
  assert.equal((await (await fetch(base + '/build-id.txt')).text()).trim(), EXPECTED_BUILD);
  const c = await signup(base);
  users.push(c);
  return c;
}

// 让第一条占住会话协程，在执行真实 INSERT 时排入后续请求。
async function gate(delay, work) {
  sql(`CREATE TRIGGER hot_gate BEFORE INSERT ON messages FOR EACH ROW DO SLEEP(${delay})`);
  try {
    return await work();
  } finally {
    sql('DROP TRIGGER hot_gate');
  }
}

function pub(c, topic, key = cmid(), extra = {}, content = 'same', timeout = 40000) {
  return c.req('pub', {topic, head: {[CMID]: key, ...extra}, content}, timeout);
}

async function unread(c, topic) {
  const from = c.meta.length;
  const initial = await c.req('get', {topic, what: 'desc'});
  const desc = await until(() => c.meta.slice(from).find(m =>
    !m.id && m.topic === topic && Number.isInteger(m.desc?.unread))?.desc);
  assert.equal(desc.seq, initial.desc.seq);
  assert.equal(desc.read || 0, initial.desc.read || 0);
  return desc;
}

async function protocol() {
  const [owner, reader, muted, removed] = await Promise.all([0, 1, 2, 1].map(account));
  const topic = await group(owner, [reader, muted, removed]);
  assert.match(topic, /^grp[\w-]+$/);
  const instance = sql(`SELECT id FROM topics WHERE name='${topic}'`);
  const expected = new Map();
  const make = (sender = owner, id = cmid(), head = {}, text = 'same') => ({sender, id, head, text});
  const send = (m, timeout) => pub(m.sender, topic, m.id, m.head, m.text, timeout);
  function accept(r, m, seq = expected.size + 1) {
    assert.equal(r.code, 202);
    assert.equal(r.params.seq, seq);
    assert.ok(!r.params.dup && !expected.has(seq));
    expected.set(seq, m);
  }
  function retry(r, seq) {
    assert.equal(r.code, 202);
    assert.equal(r.params.seq, seq);
    assert.equal(r.params.dup, true);
  }
  function checkData(data, seqs) {
    assert.deepEqual(data.map(d => d.seq), seqs);
    for (const d of data) {
      const m = expected.get(d.seq);
      assert.ok(m && d.from === m.sender.uid && d.head[CMID] === m.id && d.content === m.text);
      assert.equal(d.head.replace, m.head.replace);
    }
  }

  for (const i of range(39)) {
    const m = make();
    accept(await send(m), m, i);
  }
  const before = metrics(mode);
  const a = make(), b = make(), conflict = make(owner, a.id, {}, 'different');
  const pre = make(owner, 'FAULTprecommit-' + cmid()), post = make(owner, 'FAULTcommiterr-' + cmid());
  const lost = make(owner, 'FAULTlost-' + cmid()), tail = make();
  const burst = [a, a, b, conflict, pre, post, lost, tail];
  const replies = await gate('IF(NEW.seqid=40,0.4,0)', async () => {
    const m = make(), first = send(m);
    await sleep(70);
    const rest = Promise.all(burst.map(m => send(m)));
    accept(await first, m, 40);
    return rest;
  });
  result.first = replies.map(r => [r.code, r.params?.seq || 0, !!r.params?.dup]);
  result.fault_batches = batchCount(before, metrics(mode), burst.length);
  assert.equal(result.fault_batches, 1);
  accept(replies[0], a, 41);
  retry(replies[1], 41);
  accept(replies[2], b, 42);
  assert.equal(replies[3].code, 409);
  assert.equal(replies[3].params.what, 'cmid');
  assert.equal(replies[4].code, 500);
  assert.equal(sql(`SELECT COUNT(*) FROM msgdedup WHERE topic='${topic}' AND cmid='${pre.id}'`), '0');
  accept(replies[5], post, 43);
  assert.equal(replies[6].code, 500);
  expected.set(44, lost);
  accept(replies[7], tail, 45);
  retry(await send(lost), 44);
  accept(await send(pre), pre, 46);

  // 另在客户端丢弃一次已经到达的确认，然后用原编号重试。
  const dropped = make();
  let ignored;
  owner.dropAck = r => { ignored = r; return true; };
  try {
    await assert.rejects(send(dropped, 800), /ack timeout/);
  } finally {
    owner.dropAck = () => false;
  }
  accept(ignored, dropped, 47);
  retry(await send(dropped), 47);
  result.retried = [44, 46, 47];
  for (const c of users) {
    await until(() => live(c, topic).length >= 47);
    checkData(live(c, topic), range(47));
  }
  reader.note(topic, 'read', 40);
  await until(() => sql(`SELECT COUNT(*) FROM subscriptions WHERE topic='${topic}' AND readseqid=40`) === '1');

  // 不同事件通道之间以处理顺序为准。变更确认以后的请求必须看到新的权限。
  const edit = make(owner, cmid(), {replace: ':41'}, 'edit');
  const run = [make(), make(), edit, make(), make(), make(), make()];
  const racing = [make(muted), make(removed)];
  const [accepted, contenders, del, revoke, kick] = await Promise.all([
    Promise.all(run.map(m => send(m))), Promise.all(racing.map(m => send(m))),
    owner.req('del', {topic, what: 'msg', hard: true, delseq: [{low: 42}]}),
    owner.req('set', {topic, sub: {user: muted.uid, mode: 'JRPS'}}),
    owner.req('del', {topic, what: 'sub', user: removed.uid}),
  ]);
  for (const ctrl of [del, revoke, kick]) assert.equal(ctrl.code, 200);
  for (const [i, r] of accepted.entries()) {
    accept(r, run[i], r.params.seq);
    if (i) assert.ok(accepted[i - 1].params.seq < r.params.seq);
  }
  for (const [i, r] of contenders.entries()) {
    if (r.code === 202) accept(r, racing[i], r.params.seq);
    else assert.ok([403, 409].includes(r.code));
  }
  result.concurrent = contenders.map(r => r.code);
  const marker = make();
  const [last, denied, gone] = await Promise.all([send(marker), send(make(muted)), send(make(removed))]);
  accept(last, marker);
  assert.equal(denied.code, 403);
  assert.ok([403, 409].includes(gone.code));
  result.after_change = [last.code, denied.code, gone.code];
  const end = expected.size;
  for (const c of [reader, owner, muted]) {
    await until(() => live(c, topic).some(d => d.seq === end));
    checkData(live(c, topic), range(end));
  }
  const stopped = live(removed, topic);
  assert.ok(stopped.every(d => d.seq < end));
  checkData(stopped, range(stopped.length));
  const old = await send(b);
  retry(old, 42);
  assert.equal(old.params.deleted, true);
  const desc = await unread(reader, topic);
  assert.equal(desc.read, 40);
  assert.equal(desc.unread, end - 40 - 1);
  const visible = range(end).filter(seq => seq !== 42);
  const self = await unread(owner, topic);
  assert.equal(self.unread, visible.filter(seq => expected.get(seq).sender !== owner).length);
  checkData((await reader.history(topic)).sort((a, b) => a.seq - b.seq), visible);
  const rows = sql(`SELECT m.seqid,d.cmid,SUBSTRING_INDEX(a.uname,':',-1),COALESCE(SHA2(JSON_UNQUOTE(m.content),256),'-'),m.deletedat IS NOT NULL
    FROM messages m JOIN msgdedup d ON d.topic=m.topic AND d.seqid=m.seqid
    JOIN auth a ON a.userid=d.userid AND a.scheme='basic'
    WHERE m.topic='${topic}' ORDER BY m.seqid`).split('\n');
  assert.equal(rows.length, end);
  for (const [i, row] of rows.entries()) {
    const [seq, key, name, hash, deleted] = row.split('\t'), m = expected.get(i + 1);
    assert.equal(Number(seq), i + 1);
    assert.ok(m.id === key && name === m.sender.name);
    assert.equal(deleted, i + 1 === 42 ? '1' : '0');
    if (deleted === '0') assert.equal(hash, digest(m.text));
  }
  assert.equal(sql(`SELECT id,seqid FROM topics WHERE name='${topic}'`), instance + '\t' + end);
  assert.equal(Number(sql(`SELECT COUNT(*) FROM msgdedup WHERE topic='${topic}'`)), end);
  Object.assign(result, {end, rows: rows.length, visible: visible.length, reader_unread: desc.unread, owner_unread: self.unread});
  if (mode === 'mod') await parallelGroups();
}

async function parallelGroups() {
  const senders = users.slice(0, 4);
  const groups = await Promise.all(senders.map(c => group(c, [])));
  const before = metrics(mode);
  await gate('IF(NEW.seqid=1,0.3,0)', async () => {
    const starts = senders.map((c, i) => pub(c, groups[i]));
    await sleep(60);
    const rest = senders.map((c, i) => Promise.all(range(16).map(() => pub(c, groups[i]))));
    for (const ctrl of await Promise.all(starts)) assert.equal(ctrl.code, 202);
    for (const replies of await Promise.all(rest)) {
      assert.ok(replies.every(r => r.code === 202));
      assert.deepEqual(replies.map(r => r.params.seq), range(16).map(n => n + 1));
    }
  });
  const after = metrics(mode);
  result.parallel = {size16: batchCount(before, after, 16), refused: after[guard] - before[guard]};
  assert.deepEqual(result.parallel, {size16: senders.length, refused: 0});
}

async function pause() {
  const c = await account(0), topic = await group(c, []);
  await gate('CASE NEW.seqid WHEN 1 THEN 0.4 WHEN 2 THEN 3 ELSE 0 END', async () => {
    const first = pub(c, topic);
    await sleep(70);
    const rest = Promise.all(range(size).map(() => pub(c, topic)));
    assert.equal((await first).code, 202);
    await sleep(120);
    docker('pause');
    try {
      result.paused = now();
      const before = metrics(mode);
      const replies = await rest;
      result.replied = now();
      const after = metrics(mode);
      const delta = key => after[key] - before[key];
      result.services = delta('publish_stage_seconds_count{stage="service"}');
      result.service_ms = Math.round(delta('publish_stage_seconds_sum{stage="service"}') * 1000);
      result.saves = delta('message_batch_size_count');
      result.messages = delta('message_batch_size_sum');
      result.unknown = replies.filter(r => r.code === 500).length;
      assert.deepEqual([result.services, result.saves, result.messages, result.unknown], [1, 1, size, size]);
      assert.ok(result.service_ms >= 9000 && result.service_ms < 26000);
    } finally {
      docker('unpause');
      result.resumed = now();
    }
  });
  assert.equal(sql(`SELECT seqid FROM topics WHERE name='${topic}'`), '1');
  if (size > 1) {
    const replies = await Promise.all(range(32).map(() => pub(c, topic)));
    const refused = replies.filter(r => r.code === 503 && r.params?.what === 'overload');
    result.probe = {refused: refused.length, accepted: replies.filter(r => r.code === 202).length};
    assert.ok(refused.length > 0 && result.probe.accepted + refused.length === replies.length);
    assert.equal(metrics(mode)[guard], refused.length);
    await sleep(15000);
  }
  const healed = await Promise.all(range(16).map(() => pub(c, topic)));
  assert.ok(healed.every(r => r.code === 202));
  result.recovered = now();
}

try {
  if (scenario === 'pause') await pause();
  else await protocol();
} catch (err) {
  result.error = err.name;
  result.line = Number(err.stack.match(/hot-group\.mjs:(\d+)/)?.[1] || 0);
  process.exitCode = 1;
} finally {
  for (const c of users) c.close();
  result.node_kib = process.resourceUsage().maxRSS;
  console.log(JSON.stringify(result));
}
