// M1 T04 故障注入验收测试（仅针对 faultinject 标签构建的隔离实例 :6065）
// 运行：PROJECT=tinode-lab-fault BASE=http://127.0.0.1:6065 node tests/m1-t04-fault.mjs
import { user, group, sql, sleep, cmid, CMID } from './lib/tn.mjs';

const BASE = process.env.BASE || 'http://127.0.0.1:6065';
const PROJECT = process.env.PROJECT || 'tinode-lab-fault';
const JSON_OUT = process.argv.includes('--json');

async function getBuildId() {
  try {
    const r = await fetch(`${BASE}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

async function waitForServerUp(timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`${BASE}/build-id.txt`);
      if (r.ok) return (await r.text()).trim();
    } catch {}
    await sleep(300);
  }
  throw new Error(`server ${BASE} did not come back within ${timeoutMs}ms`);
}

function q(query) {
  return sql(query, PROJECT);
}

function dbState(topic, readerUser = 'bob') {
  const row = q(`
    SELECT
      (SELECT COUNT(*) FROM messages WHERE topic='${topic}'),
      (SELECT seqid FROM topics WHERE name='${topic}'),
      (SELECT COUNT(*) FROM msgdedup WHERE topic='${topic}'),
      COALESCE((
        SELECT GREATEST(0, t.seqid - s.readseqid)
        FROM topics t
        JOIN subscriptions s ON s.topic = t.name
        JOIN auth a ON a.userid = s.userid
        WHERE t.name='${topic}' AND a.uname='basic:${readerUser}'
        LIMIT 1
      ), -1)
  `);
  const [msgs, seqid, dedup, unread] = row.split('\t').map(Number);
  return { msgs, seqid, dedup, unread };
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
  console.log(`=== M1 T04 Fault Injection | BASE=${BASE} PROJECT=${PROJECT} BUILD=${buildId} ===`);
}
if (!buildId.includes('fault')) {
  console.error(`REFUSING TO RUN T04 ON NON-FAULT BUILD: ${buildId} (${BASE})`);
  process.exit(2);
}

// T04a: Pre-commit failure -> 500, no partial writes (messages, msgdedup, topics.seqid), retry succeeds with no seq gap
await runCase('T04a_precommit_fail', 'T04 提交前失败无部分写入，重试后序号连续无空洞', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  const g = await group(alice, [bob], 'QA-T04-Precommit');
  const before = dbState(g, 'bob');
  const bobBefore = bob.data.length;

  const id = `FAULTprecommit-${cmid().slice(0, 20)}`;
  const body = 'T04-提交前失败测试';
  const rFail = await alice.pub(g, body, { [CMID]: id });
  await sleep(250);

  const afterFail = dbState(g, 'bob');
  const bobAfterFail = bob.data.slice(bobBefore).filter(d => d.topic === g);
  const dedupRowCount = Number(q(`SELECT COUNT(*) FROM msgdedup WHERE topic='${g}' AND cmid='${id}'`));

  assert(rFail.code === 500, `expected 500 on precommit failure, got ${JSON.stringify(rFail)}`);
  assert(afterFail.msgs === before.msgs, `partial write in messages: ${before.msgs} -> ${afterFail.msgs}`);
  assert(afterFail.seqid === before.seqid, `partial update in topics.seqid: ${before.seqid} -> ${afterFail.seqid}`);
  assert(afterFail.dedup === before.dedup && dedupRowCount === 0, `partial write in msgdedup: ${dedupRowCount}`);
  assert(bobAfterFail.length === 0, `Bob received ${bobAfterFail.length} unexpected broadcasts on precommit failure`);
  assert(afterFail.unread === before.unread, `Bob unread changed on precommit failure`);

  // Retry same cmid (firstMessageFault is one-shot) -> must succeed with seq = before.seqid + 1 (no gap!)
  const rRetry = await alice.pub(g, body, { [CMID]: id });
  await sleep(250);
  const afterRetry = dbState(g, 'bob');
  const bobAfterRetry = bob.data.slice(bobBefore).filter(d => d.topic === g);

  assert(rRetry.code === 202 && !rRetry.params?.dup, `expected clean 202 on retry after rollback, got ${JSON.stringify(rRetry)}`);
  assert(rRetry.params.seq === before.seqid + 1, `seq gap detected! expected ${before.seqid + 1}, got ${rRetry.params.seq}`);
  assert(afterRetry.msgs - before.msgs === 1 && afterRetry.dedup - before.dedup === 1, `DB counts mismatch after retry`);
  assert(bobAfterRetry.length === 1, `Bob expected 1 msg after retry, got ${bobAfterRetry.length}`);

  alice.close();
  bob.close();
  return `topic=${g} precommit=500(noPartialWrite) retry=202(seq=${rRetry.params.seq},noGap)`;
});

// T04b: Post-commit process exit -> DB has row, container restarts, retry finds original seq (dup:true), next msg seq is origSeq+1
let exitRebroadcastObserved = { bobGotAfterRetry: 0, topic: '', seq: 0 };
await runCase('T04b_postcommit_exit', 'T04 提交后进程退出重启，重试找回原序号且后续序号连续', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  const g = await group(alice, [bob], 'QA-T04-Exit');
  const before = dbState(g, 'bob');

  const id = `FAULTexit-${cmid().slice(0, 20)}`;
  const body = 'T04-提交后进程退出测试';

  let exitErr = null;
  let unexpectedReply = null;
  try {
    unexpectedReply = await alice.pub(g, body, { [CMID]: id }, 5000);
  } catch (e) {
    exitErr = e.message;
  }
  assert(exitErr !== null, `expected WS disconnect/timeout due to os.Exit(3), but got reply ${JSON.stringify(unexpectedReply)}`);

  // Wait for container auto-restart
  await sleep(1000);
  const restartedBuild = await waitForServerUp(30000);

  // Verify DB already committed before retry
  const afterExitDb = dbState(g, 'bob');
  const origSeq = before.seqid + 1;
  assert(afterExitDb.msgs - before.msgs === 1, `expected committed row in DB after exit, got delta ${afterExitDb.msgs - before.msgs}`);
  assert(afterExitDb.seqid === origSeq, `expected topics.seqid=${origSeq} after exit, got ${afterExitDb.seqid}`);
  assert(afterExitDb.dedup - before.dedup === 1, `expected msgdedup row committed after exit`);

  // Reconnect fresh clients after restart
  const alice2 = await user('alice', BASE);
  const bob2 = await user('bob', BASE);
  await alice2.sub(g);
  await bob2.sub(g);
  const bob2BeforeRetry = bob2.data.length;

  // Retry with the exact same cmid & body -> must recover original seq with dup:true
  const rRetry = await alice2.pub(g, body, { [CMID]: id });
  await sleep(300);
  const afterRetryDb = dbState(g, 'bob');
  const bob2GotOnRetry = bob2.data.slice(bob2BeforeRetry).filter(d => d.topic === g && d.seq === origSeq);
  exitRebroadcastObserved = { bobGotAfterRetry: bob2GotOnRetry.length, topic: g, seq: origSeq };

  assert(
    rRetry.code === 202 && rRetry.params?.seq === origSeq && rRetry.params?.dup === true,
    `expected 202 seq=${origSeq} dup=true after restart retry, got ${JSON.stringify(rRetry)}`
  );
  assert(afterRetryDb.msgs === afterExitDb.msgs && afterRetryDb.seqid === origSeq,
    `retry created duplicate row or bumped seqid: msgs=${afterRetryDb.msgs}, seq=${afterRetryDb.seqid}`);

  // Send next normal message -> must get contiguous seq = origSeq + 1
  const rNext = await alice2.pub(g, 'T04-退出恢复后下一条', { [CMID]: cmid() });
  await sleep(250);
  const afterNextDb = dbState(g, 'bob');

  assert(rNext.code === 202 && !rNext.params?.dup && rNext.params?.seq === origSeq + 1,
    `expected next seq=${origSeq + 1}, got ${JSON.stringify(rNext)}`);
  assert(afterNextDb.msgs - before.msgs === 2 && afterNextDb.seqid === origSeq + 1,
    `final DB state mismatch: msgsDelta=${afterNextDb.msgs - before.msgs} seqid=${afterNextDb.seqid}`);

  alice2.close();
  bob2.close();
  return `topic=${g} exitErr="${exitErr}" restarted=${restartedBuild} retry=202(seq=${origSeq},dup=true) nextSeq=${rNext.params.seq} bobRebroadcastOnRetry=${bob2GotOnRetry.length}`;
});

// T04c: Post-commit error (ambiguous commit outcome, process stays alive):
// Server may either recover inline via DB re-read (202 + broadcast) OR return 500 and recover on retry; either way 1 DB row, dup=true on retry, contiguous next seq!
await runCase('T04c_postcommit_commiterr', 'T04 提交结果不明（commiterr）：持久化核实恢复、无重复写入、后续序号连续', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  const g = await group(alice, [bob], 'QA-T04-CommitErr');
  const before = dbState(g, 'bob');
  const bobBefore = bob.data.length;

  const id = `FAULTcommiterr-${cmid().slice(0, 20)}`;
  const body = 'T04-提交后错误测试';
  const r1 = await alice.pub(g, body, { [CMID]: id });
  await sleep(300);

  const after1Db = dbState(g, 'bob');
  const origSeq = before.seqid + 1;
  const bobAfter1 = bob.data.slice(bobBefore).filter(d => d.topic === g && d.seq === origSeq);

  assert(r1.code === 202 || r1.code === 500, `expected 202 (inline DB verify recovery) or 500, got ${JSON.stringify(r1)}`);
  if (r1.code === 202) {
    assert(r1.params?.seq === origSeq, `inline recovery returned wrong seq: expected ${origSeq}, got ${JSON.stringify(r1)}`);
    assert(bobAfter1.length === 1, `inline recovery returned 202 but Bob received ${bobAfter1.length} copies (expected 1)`);
  }
  assert(after1Db.msgs - before.msgs === 1 && after1Db.seqid === origSeq,
    `expected DB committed 1 row (seq=${origSeq}), got msgsDelta=${after1Db.msgs - before.msgs} seq=${after1Db.seqid}`);

  // Retry with same cmid & body -> must return 202 seq=origSeq dup=true, NO duplicate DB write
  const bobBeforeRetry = bob.data.length;
  const rRetry = await alice.pub(g, body, { [CMID]: id });
  await sleep(300);

  const afterRetryDb = dbState(g, 'bob');
  const bobAfterRetry = bob.data.slice(bobBeforeRetry).filter(d => d.topic === g && d.seq === origSeq);

  assert(
    rRetry.code === 202 && rRetry.params?.seq === origSeq && rRetry.params?.dup === true,
    `expected 202 seq=${origSeq} dup=true on retry after commiterr, got ${JSON.stringify(rRetry)}`
  );
  assert(afterRetryDb.msgs === after1Db.msgs && afterRetryDb.seqid === origSeq,
    `retry duplicated DB row or bumped seqid`);
  if (r1.code === 202) {
    assert(bobAfterRetry.length === 0, `expected 0 extra Bob broadcasts on retry after already-broadcast inline recovery, got ${bobAfterRetry.length}`);
  }

  // Next normal message -> verify contiguous seq (origSeq + 1) even without server restart!
  const rNext = await alice.pub(g, 'T04-commiterr后下一条', { [CMID]: cmid() });
  await sleep(250);
  const afterNextDb = dbState(g, 'bob');

  assert(
    rNext.code === 202 && !rNext.params?.dup && rNext.params?.seq === origSeq + 1,
    `memory seqid out of sync after commiterr! expected seq=${origSeq + 1}, got ${JSON.stringify(rNext)}`
  );
  assert(afterNextDb.msgs - before.msgs === 2 && afterNextDb.seqid === origSeq + 1,
    `DB state mismatch after next msg`);

  alice.close();
  bob.close();
  return `topic=${g} firstCode=${r1.code}(inlineRecover=${r1.code === 202}) retry=202(seq=${origSeq},dup=true) nextSeq=${rNext.params.seq} bobTotal=${bobAfter1.length + bobAfterRetry.length}`;
});

// T04d (r2 pending rework): Unbroadcasted message committed before os.Exit(3) must be re-broadcast to Bob on retry
await runCase('T04d_r2_rebroadcast_unknown_outcome', 'r2 结果不明已提交消息（进程退出未广播）在重试命中时补广播给 Bob', async () => {
  assert(
    exitRebroadcastObserved.bobGotAfterRetry === 1,
    `expected Bob to receive 1 re-broadcast {data} for seq=${exitRebroadcastObserved.seq} on retry after FAULTexit, got ${exitRebroadcastObserved.bobGotAfterRetry}`
  );
  return `topic=${exitRebroadcastObserved.topic} seq=${exitRebroadcastObserved.seq} bobGotRebroadcast=1`;
}, { pendingRework: true });

const summary = {
  suite: 'm1-t04-fault',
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
  console.log(`--- T04 Fault Summary: PASS=${pass} FAIL=${fail} 待后端返工=${pending} ---`);
}

process.exit(results.some(r => r.status !== 'PASS') ? 1 : 0);
