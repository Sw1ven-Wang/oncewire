// M1 协议级独立验收套件
// 运行：PROJECT=tinode-lab-mod BASE=http://127.0.0.1:6060 node tests/m1-protocol.mjs
// 对照：PROJECT=tinode-lab-base BASE=http://127.0.0.1:6070 node tests/m1-protocol.mjs
import { user, group, sql, sleep, cmid, CMID } from './lib/tn.mjs';

const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const PROJECT = process.env.PROJECT || 'tinode-lab-mod';
const JSON_OUT = process.argv.includes('--json');

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

function q(query) {
  return sql(query, PROJECT);
}

function dbState(topic, readerUser = 'bob') {
  const row = q(`
    SELECT
      (SELECT COUNT(*) FROM messages WHERE topic='${topic}'),
      (SELECT seqid FROM topics WHERE name='${topic}'),
      COALESCE((
        SELECT GREATEST(0, t.seqid - s.readseqid)
        FROM topics t
        JOIN subscriptions s ON s.topic = t.name
        JOIN auth a ON a.userid = s.userid
        WHERE t.name='${topic}' AND a.uname='basic:${readerUser}'
        LIMIT 1
      ), -1)
  `);
  const [msgs, seqid, unread] = row.split('\t').map(Number);
  return { msgs, seqid, unread };
}

async function protoUnread(client, topicName) {
  const meta = await client.req('get', { topic: 'me', what: 'sub' }, 5000);
  const sub = meta.sub?.find(s => s.topic === topicName);
  if (!sub) return null;
  return Math.max(0, (sub.seq || 0) - (sub.read || 0));
}

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

const results = [];
async function runCase(id, name, fn, { pendingRework = false } = {}) {
  const t0 = performance.now();
  try {
    const detail = await fn();
    const ms = Math.round(performance.now() - t0);
    results.push({ id, name, status: 'PASS', ms, detail: detail || '' });
    if (!JSON_OUT) console.log(`[PASS] ${id} ${name} (${ms}ms) ${detail || ''}`);
  } catch (err) {
    const ms = Math.round(performance.now() - t0);
    const status = pendingRework ? 'PENDING_REWORK' : 'FAIL';
    results.push({ id, name, status, ms, error: err.message });
    if (!JSON_OUT) {
      const label = pendingRework ? '待后端返工' : 'FAIL';
      console.log(`[${label}] ${id} ${name} (${ms}ms): ${err.message}`);
    }
  }
}

const buildId = await getBuildId();
if (!JSON_OUT) {
  console.log(`=== M1 Protocol Acceptance | BASE=${BASE} PROJECT=${PROJECT} BUILD=${buildId} ===`);
}

const alice = await user('alice', BASE);
const bob = await user('bob', BASE);
await bob.sub('me', { get: { what: 'sub' } });

// P1 / T02: Drop first ack + 20 concurrent retries with same cmid
await runCase('P1_T02_lost_ack_concurrent_20', 'T02 丢首次确认后同编号并发重试 20 次', async () => {
  const g = await group(alice, [bob], 'QA-T02');
  const before = dbState(g, 'bob');
  const beforeProtoUnread = await protoUnread(bob, g);
  const bobBefore = bob.data.length;

  const id = cmid();
  const content = 'T02-并发重试消息-' + id.slice(0, 8);
  let droppedCtrl = null;
  alice.dropAck = ctrl => {
    if (ctrl.code === 202 && ctrl.params?.seq && !droppedCtrl) {
      droppedCtrl = ctrl;
      return true;
    }
    return false;
  };

  let firstTimedOut = false;
  await alice.pub(g, content, { [CMID]: id }, 800).catch(() => {
    firstTimedOut = true;
  });
  alice.dropAck = () => false;

  assert(firstTimedOut, 'expected first pub to time out due to dropped ack');
  assert(droppedCtrl && droppedCtrl.code === 202 && droppedCtrl.params?.seq, 'expected server to have sent first 202 ack before drop');
  const origSeq = droppedCtrl.params.seq;
  const origTs = droppedCtrl.ts;

  // Fire 20 concurrent retries with the same cmid & identical content
  const retries = await Promise.all(
    Array.from({ length: 20 }, () => alice.pub(g, content, { [CMID]: id }, 10000))
  );
  await sleep(400);

  const after = dbState(g, 'bob');
  const afterProtoUnread = await protoUnread(bob, g);
  const bobGot = bob.data.slice(bobBefore).filter(d => d.topic === g);
  const badReplies = retries.filter(r =>
    r.code !== 202 || r.params?.seq !== origSeq || r.params?.dup !== true || r.ts !== origTs
  );

  assert(
    badReplies.length === 0,
    `expected all 20 retries to return 202 seq=${origSeq} dup=true ts=${origTs}; bad=${badReplies.length}, sample=${JSON.stringify(badReplies[0])}`
  );
  assert(after.msgs - before.msgs === 1, `DB messages delta expected 1, got ${after.msgs - before.msgs}`);
  assert(after.seqid - before.seqid === 1 && after.seqid === origSeq, `topics.seqid expected ${origSeq} (delta 1), got ${after.seqid} (delta ${after.seqid - before.seqid})`);
  assert(bobGot.length === 1, `Bob expected 1 data broadcast, got ${bobGot.length}`);
  assert(after.unread - before.unread === 1, `Bob DB unread delta expected 1, got ${after.unread - before.unread}`);
  assert(afterProtoUnread - beforeProtoUnread === 1, `Bob proto unread delta expected 1, got ${afterProtoUnread - beforeProtoUnread}`);

  // Also verify cold 20-way simultaneous insert race with a brand new cmid
  const raceBefore = dbState(g, 'bob');
  const raceBobBefore = bob.data.length;
  const raceId = cmid();
  const raceBody = 'T02-冷并发写入竞争-' + raceId.slice(0, 8);
  const raceReplies = await Promise.all(
    Array.from({ length: 20 }, () => alice.pub(g, raceBody, { [CMID]: raceId }, 10000))
  );
  await sleep(350);
  const raceAfter = dbState(g, 'bob');
  const raceBobGot = bob.data.slice(raceBobBefore).filter(d => d.topic === g);
  const race202 = raceReplies.filter(r => r.code === 202);
  const raceSeqs = new Set(race202.map(r => r.params?.seq));
  const raceFirsts = race202.filter(r => !r.params?.dup);
  const raceDups = race202.filter(r => r.params?.dup === true);
  assert(race202.length === 20, `cold 20-way race: expected all 20 to return 202, got ${race202.length} (sample err: ${JSON.stringify(raceReplies.find(r => r.code !== 202))})`);
  assert(raceSeqs.size === 1, `cold 20-way race: expected 1 unique seq, got ${[...raceSeqs]}`);
  assert(raceFirsts.length === 1 && raceDups.length === 19, `cold 20-way race: expected 1 first + 19 dup, got ${raceFirsts.length} first + ${raceDups.length} dup`);
  assert(raceAfter.msgs - raceBefore.msgs === 1 && raceAfter.seqid - raceBefore.seqid === 1, `cold 20-way race DB delta expected +1, got msgs=${raceAfter.msgs - raceBefore.msgs} seq=${raceAfter.seqid - raceBefore.seqid}`);
  assert(raceBobGot.length === 1, `cold 20-way race: Bob expected 1 copy, got ${raceBobGot.length}`);

  return `topic=${g} seq=${origSeq} retries=20/20(dup=true) coldRace=1+19dup dbRows=+1/+1 bobCopies=1/1 unread=+1`;
});

// P2 / T03a: Same content, two different cmids
await runCase('P2_T03_same_content_two_cmids', 'T03 同文两编号保留两条', async () => {
  const g = await group(alice, [bob], 'QA-T03a');
  const before = dbState(g, 'bob');
  const beforeProtoUnread = await protoUnread(bob, g);
  const bobBefore = bob.data.length;

  const text = '相同的消息内容-' + cmid().slice(0, 8);
  const r1 = await alice.pub(g, text, { [CMID]: cmid() });
  const r2 = await alice.pub(g, text, { [CMID]: cmid() });
  await sleep(300);

  const after = dbState(g, 'bob');
  const afterProtoUnread = await protoUnread(bob, g);
  const bobGot = bob.data.slice(bobBefore).filter(d => d.topic === g);

  assert(r1.code === 202 && !r1.params?.dup, `r1 unexpected: ${JSON.stringify(r1)}`);
  assert(r2.code === 202 && !r2.params?.dup, `r2 unexpected: ${JSON.stringify(r2)}`);
  assert(r2.params.seq === r1.params.seq + 1, `expected sequential seqs, got ${r1.params.seq}, ${r2.params.seq}`);
  assert(after.msgs - before.msgs === 2, `DB messages delta expected 2, got ${after.msgs - before.msgs}`);
  assert(after.seqid - before.seqid === 2, `topics.seqid delta expected 2, got ${after.seqid - before.seqid}`);
  assert(bobGot.length === 2, `Bob expected 2 copies, got ${bobGot.length}`);
  assert(after.unread - before.unread === 2, `Bob DB unread delta expected 2, got ${after.unread - before.unread}`);
  assert(afterProtoUnread - beforeProtoUnread === 2, `Bob proto unread delta expected 2, got ${afterProtoUnread - beforeProtoUnread}`);

  return `topic=${g} seqs=${r1.params.seq},${r2.params.seq} dbRows=+2 bobCopies=2 unread=+2`;
});

// P3 / T03b: Same cmid, different content (conflict 409) + canonical JSON key-order equivalence
await runCase('P3_T03_same_cmid_diff_content', 'T03 同编号不同内容 409 冲突与规范 JSON 判等', async () => {
  const g = await group(alice, [bob], 'QA-T03b');
  const id = cmid();
  const r1 = await alice.pub(g, '内容版本A', { [CMID]: id });
  assert(r1.code === 202 && r1.params?.seq, `r1 failed: ${JSON.stringify(r1)}`);
  await sleep(200);

  const mid = dbState(g, 'bob');
  const midProtoUnread = await protoUnread(bob, g);
  const bobMid = bob.data.length;

  const rConflict = await alice.pub(g, '内容版本B-冲突', { [CMID]: id });
  await sleep(300);

  const afterConflict = dbState(g, 'bob');
  const afterProtoUnread = await protoUnread(bob, g);
  const bobGotConflict = bob.data.slice(bobMid).filter(d => d.topic === g);

  assert(
    rConflict.code === 409 && rConflict.text === 'message id conflict' && rConflict.params?.what === 'cmid',
    `expected 409 "message id conflict" params.what="cmid", got ${JSON.stringify(rConflict)}`
  );
  assert(afterConflict.msgs === mid.msgs, `DB messages changed on conflict: ${mid.msgs} -> ${afterConflict.msgs}`);
  assert(afterConflict.seqid === mid.seqid, `topics.seqid changed on conflict: ${mid.seqid} -> ${afterConflict.seqid}`);
  assert(bobGotConflict.length === 0, `Bob received ${bobGotConflict.length} unexpected msgs on conflict`);
  assert(afterConflict.unread === mid.unread && afterProtoUnread === midProtoUnread, `Bob unread changed on conflict`);

  // Also test canonical JSON (different key order -> same hash -> 202 dup:true; different head -> 409)
  const idCanon = cmid();
  const c1 = await alice.pub(g, { txt: 'canon', fmt: [{ at: 0, len: 5 }] }, { [CMID]: idCanon, 'x-tag': 'v1' });
  assert(c1.code === 202, `canonical first pub failed: ${JSON.stringify(c1)}`);
  const c2 = await alice.pub(g, { fmt: [{ len: 5, at: 0 }], txt: 'canon' }, { 'x-tag': 'v1', [CMID]: idCanon });
  assert(c2.code === 202 && c2.params?.dup === true && c2.params?.seq === c1.params.seq,
    `expected canonical key-order retry to dedup 202 dup=true, got ${JSON.stringify(c2)}`);
  const c3 = await alice.pub(g, { txt: 'canon', fmt: [{ at: 0, len: 5 }] }, { [CMID]: idCanon, 'x-tag': 'v2' });
  assert(c3.code === 409 && c3.params?.what === 'cmid',
    `expected head-change conflict 409, got ${JSON.stringify(c3)}`);

  return `topic=${g} conflict=409(what=cmid) canonDup=202(dup=true) headConflict=409 dbRows unchanged`;
});

// P4: cmid format boundaries
await runCase('P4_cmid_format_bounds', '编号格式边界校验（非法 400 / 16 与 64 合法）', async () => {
  const g = await group(alice, [bob], 'QA-Bounds');
  const before = dbState(g, 'bob');
  const beforeProtoUnread = await protoUnread(bob, g);
  const bobBefore = bob.data.length;

  const invalids = [
    ['empty', ''],
    ['len15', 'a'.repeat(15)],
    ['len65', 'a'.repeat(65)],
    ['space', 'valid_prefix 1234'],
    ['bang', 'valid_prefix_123!'],
    ['dot', 'valid_prefix.1234'],
    ['slash', 'valid_prefix/1234'],
    ['non_ascii', '中文编号1234567890123456'],
    ['number', 1234567890123456],
  ];

  const badFailures = [];
  for (const [label, val] of invalids) {
    const r = await alice.pub(g, 'invalid-' + label, { [CMID]: val });
    if (r.code !== 400 || r.params?.what !== 'cmid') {
      badFailures.push(`${label}: got ${r.code} params=${JSON.stringify(r.params)}`);
    }
  }
  await sleep(250);
  const afterInvalid = dbState(g, 'bob');
  const bobAfterInvalid = bob.data.slice(bobBefore).filter(d => d.topic === g);
  const protoAfterInvalid = await protoUnread(bob, g);

  assert(badFailures.length === 0, `invalid cmids not rejected with 400/cmid: ${badFailures.join('; ')}`);
  assert(afterInvalid.msgs === before.msgs, `DB messages changed on invalid cmids: ${before.msgs} -> ${afterInvalid.msgs}`);
  assert(afterInvalid.seqid === before.seqid, `topics.seqid changed on invalid cmids`);
  assert(bobAfterInvalid.length === 0, `Bob got ${bobAfterInvalid.length} msgs for invalid cmids`);
  assert(afterInvalid.unread === before.unread && protoAfterInvalid === beforeProtoUnread, `Bob unread changed on invalid cmids`);

  // Valid exact 16 and 64 chars
  const valid16 = 'Aa09_-Bb18_-Cc27';
  const valid64 = 'A'.repeat(20) + 'zZ09_-' + '1'.repeat(38);
  assert(valid16.length === 16 && valid64.length === 64, 'test bug: invalid boundary lengths');

  const v16a = await alice.pub(g, 'bound-16', { [CMID]: valid16 });
  const v16b = await alice.pub(g, 'bound-16', { [CMID]: valid16 });
  const v64a = await alice.pub(g, 'bound-64', { [CMID]: valid64 });
  const v64b = await alice.pub(g, 'bound-64', { [CMID]: valid64 });
  await sleep(300);

  assert(v16a.code === 202 && !v16a.params?.dup, `16-char first failed: ${JSON.stringify(v16a)}`);
  assert(v16b.code === 202 && v16b.params?.dup === true && v16b.params?.seq === v16a.params.seq, `16-char retry failed: ${JSON.stringify(v16b)}`);
  assert(v64a.code === 202 && !v64a.params?.dup, `64-char first failed: ${JSON.stringify(v64a)}`);
  assert(v64b.code === 202 && v64b.params?.dup === true && v64b.params?.seq === v64a.params.seq, `64-char retry failed: ${JSON.stringify(v64b)}`);

  const afterValid = dbState(g, 'bob');
  const bobAfterValid = bob.data.slice(bobBefore).filter(d => d.topic === g);
  const protoAfterValid = await protoUnread(bob, g);
  assert(afterValid.msgs - before.msgs === 2, `DB messages delta expected 2, got ${afterValid.msgs - before.msgs}`);
  assert(afterValid.seqid - before.seqid === 2, `topics.seqid delta expected 2, got ${afterValid.seqid - before.seqid}`);
  assert(bobAfterValid.length === 2, `Bob expected 2 copies, got ${bobAfterValid.length}`);
  assert(afterValid.unread - before.unread === 2 && protoAfterValid - beforeProtoUnread === 2, `Bob unread delta expected 2`);

  return `topic=${g} invalid=${invalids.length}/${invalids.length}(400) valid16/64=202+dup dbRows=+2 bobCopies=2 unread=+2`;
});

// P5 / T05a: Legacy client without cmid
await runCase('P5_T05_legacy_no_cmid', 'T05 旧客户端无编号兼容发送', async () => {
  const g = await group(alice, [bob], 'QA-Legacy');
  const before = dbState(g, 'bob');
  const beforeProtoUnread = await protoUnread(bob, g);
  const bobBefore = bob.data.length;

  const r1 = await alice.pub(g, 'legacy-same-text');
  const r2 = await alice.pub(g, 'legacy-same-text');
  const r3 = await alice.pub(g, 'legacy-with-other-head', { 'x-legacy': '1' });
  await sleep(300);

  const after = dbState(g, 'bob');
  const afterProtoUnread = await protoUnread(bob, g);
  const bobGot = bob.data.slice(bobBefore).filter(d => d.topic === g);

  for (const r of [r1, r2, r3]) {
    assert(r.code === 202 && !r.params?.dup, `legacy pub failed: ${JSON.stringify(r)}`);
  }
  assert(after.msgs - before.msgs === 3, `DB messages delta expected 3, got ${after.msgs - before.msgs}`);
  assert(after.seqid - before.seqid === 3, `topics.seqid delta expected 3, got ${after.seqid - before.seqid}`);
  assert(bobGot.length === 3, `Bob expected 3 copies, got ${bobGot.length}`);
  assert(after.unread - before.unread === 3 && afterProtoUnread - beforeProtoUnread === 3, `Bob unread delta expected 3`);

  return `topic=${g} seqs=${r1.params.seq},${r2.params.seq},${r3.params.seq} dbRows=+3 bobCopies=3 unread=+3`;
});

// P6: Retry after losing write permission
await runCase('P6_lost_write_perm_retry', '失去写权限后同编号重试被 403 拒绝', async () => {
  const g = await group(bob, [alice], 'QA-LostWrite');
  const id = cmid();
  const r1 = await alice.pub(g, '有权限时发送', { [CMID]: id });
  assert(r1.code === 202 && r1.params?.seq, `initial send failed: ${JSON.stringify(r1)}`);
  await sleep(200);

  const mid = dbState(g, 'bob');
  const midProtoUnread = await protoUnread(bob, g);
  const bobMid = bob.data.length;

  // Bob revokes Alice's W (write) permission
  const revoke = await bob.req('set', { topic: g, sub: { user: alice.uid, mode: 'JRPS' } });
  assert(revoke.code === 200, `revoke W failed: ${JSON.stringify(revoke)}`);
  await sleep(150);

  const rRetry = await alice.pub(g, '有权限时发送', { [CMID]: id });
  await sleep(300);

  const after = dbState(g, 'bob');
  const afterProtoUnread = await protoUnread(bob, g);
  const bobGot = bob.data.slice(bobMid).filter(d => d.topic === g);

  assert(rRetry.code === 403, `expected 403 after losing write permission, got ${JSON.stringify(rRetry)}`);
  assert(after.msgs === mid.msgs, `DB messages changed: ${mid.msgs} -> ${after.msgs}`);
  assert(after.seqid === mid.seqid, `topics.seqid changed: ${mid.seqid} -> ${after.seqid}`);
  assert(bobGot.length === 0, `Bob received ${bobGot.length} unexpected broadcasts`);
  assert(after.unread === mid.unread && afterProtoUnread === midProtoUnread, `Bob unread changed`);

  return `topic=${g} afterRevokeW=${rRetry.code} dbRows unchanged bobCopies=0 unread unchanged`;
});

// P7: Hard delete + late retry does NOT resurrect message
await runCase('P7_hard_delete_late_retry', '硬删除后迟到重试返回 deleted:true 且不复活', async () => {
  const g = await group(alice, [bob], 'QA-HardDel');
  const id = cmid();
  const body = '即将被硬删除的消息-' + id.slice(0, 8);
  const r1 = await alice.pub(g, body, { [CMID]: id });
  assert(r1.code === 202 && r1.params?.seq, `initial send failed: ${JSON.stringify(r1)}`);
  const origSeq = r1.params.seq;
  await sleep(200);

  const delRes = await alice.req('del', {
    topic: g,
    what: 'msg',
    hard: true,
    delseq: [{ low: origSeq }],
  });
  assert(delRes.code === 200, `hard delete failed: ${JSON.stringify(delRes)}`);
  await sleep(200);

  const delRowBefore = q(`SELECT IF(deletedat IS NOT NULL, 1, 0), IF(content IS NULL, 1, 0) FROM messages WHERE topic='${g}' AND seqid=${origSeq}`);
  assert(delRowBefore === '1\t1', `expected row to be hard-deleted in DB, got ${delRowBefore}`);

  const mid = dbState(g, 'bob');
  const midProtoUnread = await protoUnread(bob, g);
  const bobMid = bob.data.length;

  const rLate = await alice.pub(g, body, { [CMID]: id });
  await sleep(300);

  const after = dbState(g, 'bob');
  const afterProtoUnread = await protoUnread(bob, g);
  const bobGot = bob.data.slice(bobMid).filter(d => d.topic === g);
  const delRowAfter = q(`SELECT IF(deletedat IS NOT NULL, 1, 0), IF(content IS NULL, 1, 0) FROM messages WHERE topic='${g}' AND seqid=${origSeq}`);
  const hist = await alice.history(g);
  const resurrected = hist.some(d => d.seq === origSeq || d.content === body);

  assert(
    rLate.code === 202 && rLate.params?.seq === origSeq && rLate.params?.dup === true && rLate.params?.deleted === true,
    `expected 202 seq=${origSeq} dup=true deleted=true, got ${JSON.stringify(rLate)}`
  );
  assert(after.msgs === mid.msgs, `DB messages row count changed: ${mid.msgs} -> ${after.msgs}`);
  assert(after.seqid === mid.seqid, `topics.seqid changed: ${mid.seqid} -> ${after.seqid}`);
  assert(delRowAfter === '1\t1', `hard-deleted row mutated: ${delRowAfter}`);
  assert(!resurrected, `deleted message resurrected in history: ${JSON.stringify(hist)}`);
  assert(bobGot.length === 0, `Bob received ${bobGot.length} unexpected msgs on late retry`);
  assert(after.unread === mid.unread && afterProtoUnread === midProtoUnread, `Bob unread changed`);

  // Also verify late retry with DIFFERENT content on hard-deleted cmid still returns 409 conflict
  const rLateConflict = await alice.pub(g, body + '-tampered', { [CMID]: id });
  assert(
    rLateConflict.code === 409 && rLateConflict.params?.what === 'cmid',
    `expected 409 conflict for different content on hard-deleted cmid, got ${JSON.stringify(rLateConflict)}`
  );

  return `topic=${g} seq=${origSeq} lateRetry=202(dup=true,deleted=true) lateConflict=409 resurrected=false dbRows unchanged bobCopies=0`;
});

// P8: P2P canonical topic key dedup
await runCase('P8_p2p_canonical_dedup', '私聊规范会话名 p2pXXX 去重验证', async () => {
  const s1 = await alice.sub(bob.uid);
  const s2 = await bob.sub(alice.uid);
  assert(s1.code < 300 && s2.code < 300, `p2p sub failed: ${JSON.stringify(s1)} ${JSON.stringify(s2)}`);

  // Ensure canonical p2p topic exists in DB (sending a seed message if first time, or query directly)
  const p2pName = q(`
    SELECT s1.topic FROM subscriptions s1
    JOIN subscriptions s2 ON s1.topic = s2.topic
    JOIN auth a1 ON a1.userid = s1.userid AND a1.uname = 'basic:alice'
    JOIN auth a2 ON a2.userid = s2.userid AND a2.uname = 'basic:bob'
    WHERE s1.topic LIKE 'p2p%' LIMIT 1
  `);
  assert(p2pName && p2pName.startsWith('p2p'), `could not find canonical p2p topic, got: ${p2pName}`);

  const before = dbState(p2pName, 'bob');
  const bobBefore = bob.data.length;
  const id = cmid();
  const text = 'P2P-去重消息-' + id.slice(0, 8);

  let droppedCtrl = null;
  alice.dropAck = ctrl => {
    if (ctrl.code === 202 && ctrl.params?.seq && !droppedCtrl) {
      droppedCtrl = ctrl;
      return true;
    }
    return false;
  };
  await alice.pub(bob.uid, text, { [CMID]: id }, 800).catch(() => {});
  alice.dropAck = () => false;
  assert(droppedCtrl && droppedCtrl.params?.seq, 'expected P2P first ack to be dropped');

  const retry = await alice.pub(bob.uid, text, { [CMID]: id });
  await sleep(300);

  const after = dbState(p2pName, 'bob');
  const bobGot = bob.data.slice(bobBefore).filter(d => d.topic === alice.uid);

  assert(
    retry.code === 202 && retry.params?.seq === droppedCtrl.params.seq && retry.params?.dup === true,
    `expected P2P retry 202 seq=${droppedCtrl.params.seq} dup=true, got ${JSON.stringify(retry)}`
  );
  assert(after.msgs - before.msgs === 1, `P2P DB messages delta expected 1, got ${after.msgs - before.msgs}`);
  assert(after.seqid - before.seqid === 1, `P2P topics.seqid delta expected 1, got ${after.seqid - before.seqid}`);
  assert(bobGot.length === 1, `Bob expected 1 P2P copy, got ${bobGot.length}`);
  assert(after.unread - before.unread === 1, `Bob P2P DB unread delta expected 1, got ${after.unread - before.unread}`);

  return `p2p=${p2pName} seq=${retry.params.seq} dup=true dbRows=+1 bobCopies=1 unread=+1`;
});

// P9 (r2 pending rework): Missing attachment 422
await runCase('P9_r2_missing_attachment_422', 'r2 附件缺失：无编号照常 202，有编号 422 且无部分写入', async () => {
  const g = await group(alice, [bob], 'QA-MissingAtt');
  const extra = { attachments: ['/v0/file/s/AAAAAAAAAAE.bin'] };
  const sendWithExtra = (head) => {
    const reqId = `att-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    return new Promise((resolve, reject) => {
      const t = setTimeout(() => { alice.pending.delete(reqId); reject(new Error('ack timeout')); }, 5000);
      alice.pending.set(reqId, {
        ok: v => { clearTimeout(t); resolve(v); },
        rej: e => { clearTimeout(t); reject(e); },
      });
      alice.ws.send(JSON.stringify({
        pub: { id: reqId, topic: g, content: '缺失附件测试', ...(head ? { head } : {}) },
        extra,
      }));
    });
  };

  const before = dbState(g, 'bob');
  const rNoCmid = await sendWithExtra(null);
  await sleep(200);
  const mid = dbState(g, 'bob');
  const bobMid = bob.data.length;

  assert(rNoCmid.code === 202 && mid.msgs - before.msgs === 1 && mid.seqid - before.seqid === 1,
    `legacy missing attachment failed: code=${rNoCmid.code} msgs=${mid.msgs - before.msgs} seq=${mid.seqid - before.seqid}`);

  const rWithCmid = await sendWithExtra({ [CMID]: cmid() });
  await sleep(300);
  const after = dbState(g, 'bob');
  const bobAfter = bob.data.slice(bobMid).filter(d => d.topic === g);

  assert(
    rWithCmid.code === 422 && rWithCmid.params?.what === 'attachment',
    `expected 422 params.what="attachment", got ${JSON.stringify(rWithCmid)}`
  );
  assert(after.msgs === mid.msgs && after.seqid === mid.seqid, `DB mutated on missing attachment: msgs=${after.msgs - mid.msgs}, seq=${after.seqid - mid.seqid}`);
  assert(bobAfter.length === 0, `Bob received ${bobAfter.length} unexpected msgs`);

  return `topic=${g} noCmid=202 withCmid=422(what=attachment) noPartialWrite`;
}, { pendingRework: true });

// P10 (r2 pending rework): Cluster unloaded topic 202 without seq
await runCase('P10_r2_cluster_unloaded_202_noseq', 'r2 集群未加载会话无 seq 的 202（后端返工项）', async () => {
  throw new Error('后端 r2 返工尚未部署集群未加载会话处理（单机环境 :6060 无集群代理；前端对无 seq 202 的处理见浏览器用例 B3）');
}, { pendingRework: true });

alice.close();
bob.close();

const summary = {
  suite: 'm1-protocol',
  base: BASE,
  project: PROJECT,
  buildId,
  results,
};

if (JSON_OUT) {
  console.log(JSON.stringify(summary, null, 2));
} else {
  const pass = results.filter(r => r.status === 'PASS').length;
  const fail = results.filter(r => r.status === 'FAIL').length;
  const pending = results.filter(r => r.status === 'PENDING_REWORK').length;
  console.log(`--- Protocol Summary: PASS=${pass} FAIL=${fail} 待后端返工=${pending} ---`);
}

const hasFailure = results.some(r => r.status !== 'PASS');
process.exit(hasFailure ? 1 : 0);
