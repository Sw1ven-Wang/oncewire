// M1 T04 故障注入验收测试（r3，仅针对 faultinject 标签构建的隔离实例 :6065）
// 运行：PROJECT=tinode-lab-fault BASE=http://127.0.0.1:6065 node tests/m1-t04-fault.mjs
import {execFileSync} from 'node:child_process';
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
  console.log(`=== M1 T04 Fault Injection (r3) | BASE=${BASE} PROJECT=${PROJECT} BUILD=${buildId} ===`);
}
const head = execFileSync('git', ['rev-parse', 'HEAD'], {cwd: new URL('..', import.meta.url), encoding: 'utf8'}).trim();
if (buildId !== `im-${head}-fault`) {
  console.error(`REFUSING TO RUN T04 ON NON-FAULT BUILD: ${buildId} (${BASE})`);
  process.exit(2);
}

// T04a: Pre-commit failure -> 500, no partial writes, retry succeeds with no seq gap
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

// T04b + T04d (r3): Post-commit process exit -> container restarts -> Bob rejoins & pulls history (exactly 1 copy) -> Alice retries (dup:true, no new DB row) -> next msg contiguous seq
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

  await sleep(1000);
  const restartedBuild = await waitForServerUp(30000);

  const afterExitDb = dbState(g, 'bob');
  const origSeq = before.seqid + 1;
  assert(afterExitDb.msgs - before.msgs === 1, `expected committed row in DB after exit, got delta ${afterExitDb.msgs - before.msgs}`);
  assert(afterExitDb.seqid === origSeq, `expected topics.seqid=${origSeq} after exit, got ${afterExitDb.seqid}`);
  assert(afterExitDb.dedup - before.dedup === 1, `expected msgdedup row committed after exit`);

  const alice2 = await user('alice', BASE);
  const bob2 = await user('bob', BASE);
  await alice2.sub(g);
  await bob2.sub(g);

  // Retry with the exact same cmid & body -> must recover original seq with dup:true and not add a new row
  const rRetry = await alice2.pub(g, body, { [CMID]: id });
  await sleep(250);
  const afterRetryDb = dbState(g, 'bob');

  assert(
    rRetry.code === 202 && rRetry.params?.seq === origSeq && rRetry.params?.dup === true,
    `expected 202 seq=${origSeq} dup=true after restart retry, got ${JSON.stringify(rRetry)}`
  );
  assert(afterRetryDb.msgs === afterExitDb.msgs && afterRetryDb.seqid === origSeq,
    `retry created duplicate row or bumped seqid: msgs=${afterRetryDb.msgs}, seq=${afterRetryDb.seqid}`);

  // Send next normal message -> contiguous seq = origSeq + 1
  const rNext = await alice2.pub(g, 'T04-退出恢复后下一条', { [CMID]: cmid() });
  await sleep(250);
  const afterNextDb = dbState(g, 'bob');

  assert(rNext.code === 202 && !rNext.params?.dup && rNext.params?.seq === origSeq + 1,
    `expected next seq=${origSeq + 1}, got ${JSON.stringify(rNext)}`);
  assert(afterNextDb.msgs - before.msgs === 2 && afterNextDb.seqid === origSeq + 1,
    `final DB state mismatch: msgsDelta=${afterNextDb.msgs - before.msgs} seqid=${afterNextDb.seqid}`);

  alice2.close();
  bob2.close();
  return `topic=${g} exitErr="${exitErr}" restarted=${restartedBuild} retry=202(seq=${origSeq},dup=true) nextSeq=${rNext.params.seq}`;
});

// T04d (r3): After FAULTexit-, Bob rejoins & fetches history -> gets exactly 1 copy of the committed message; Alice retries -> dup:true, DB still 1 row
await runCase('T04d_r3_exit_history_recovery', 'T04d (r3) FAULTexit 后 Bob 重连拉历史恰得 1 份，Alice 重试得 dup 且库中仅 1 行', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  const g = await group(alice, [bob], 'QA-T04d-ExitHist');
  const before = dbState(g, 'bob');

  const id = `FAULTexit-${cmid().slice(0, 20)}`;
  const body = 'T04d-退出后历史补齐测试';
  let exitErr = null;
  try {
    await alice.pub(g, body, { [CMID]: id }, 5000);
  } catch (e) {
    exitErr = e.message;
  }
  assert(exitErr !== null, 'expected FAULTexit disconnect/timeout');

  await sleep(1000);
  await waitForServerUp(30000);

  const origSeq = before.seqid + 1;
  const bob2 = await user('bob', BASE);
  await bob2.sub(g);
  const histBeforeRetry = await bob2.history(g);
  const matchingBefore = histBeforeRetry.filter(d => d.seq === origSeq && d.head?.[CMID] === id && d.content === body);
  assert(
    histBeforeRetry.length === 1 && matchingBefore.length === 1,
    `expected Bob history to have exactly 1 copy of seq=${origSeq}, got total=${histBeforeRetry.length} matching=${matchingBefore.length}`
  );

  const alice2 = await user('alice', BASE);
  await alice2.sub(g);
  const rRetry = await alice2.pub(g, body, { [CMID]: id });
  await sleep(250);

  const afterRetryDb = dbState(g, 'bob');
  const histAfterRetry = await bob2.history(g);

  assert(
    rRetry.code === 202 && rRetry.params?.seq === origSeq && rRetry.params?.dup === true,
    `expected 202 seq=${origSeq} dup=true on retry, got ${JSON.stringify(rRetry)}`
  );
  assert(afterRetryDb.msgs - before.msgs === 1 && afterRetryDb.seqid === origSeq,
    `retry added a message row! msgs=${afterRetryDb.msgs - before.msgs} seqid=${afterRetryDb.seqid}`);
  assert(histAfterRetry.length === 1, `Bob history count after retry expected 1, got ${histAfterRetry.length}`);

  alice2.close();
  bob2.close();
  return `topic=${g} bobHistory=1(seq=${origSeq}) aliceRetry=202(dup=true) dbRows=1`;
});

// T04c: Post-commit error (commiterr, verification succeeds -> inline recovery)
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

// T04e-1: FAULTlost- (commit succeeds, commit response AND verification both fail, process stays alive) + Carol posts next before Alice retries
await runCase('T04e_lost_interleaved_carol', 'T04e (变体1) FAULTlost 首次500后 Carol 插话，Bob 顺序收齐两条各1份，Alice重试得dup不重广', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  const carol = await user('carol', BASE);
  await bob.sub('me', { get: { what: 'sub' } });

  const g = await group(alice, [bob, carol], 'QA-T04e-Interleaved');
  const before = dbState(g, 'bob');
  const beforeProtoUnread = await protoUnread(bob, g);
  const bobStartIdx = bob.data.length;

  const id1 = `FAULTlost-${cmid().slice(0, 20)}`;
  const body1 = 'T04e-Alice结果不明消息';
  const r1 = await alice.pub(g, body1, { [CMID]: id1 });
  await sleep(250);

  const seq1 = before.seqid + 1;
  assert(r1.code === 500, `expected 500 on FAULTlost initial send, got ${JSON.stringify(r1)}`);
  const dbAfter1 = dbState(g, 'bob');
  assert(dbAfter1.msgs - before.msgs === 1 && dbAfter1.seqid === seq1,
    `expected DB committed row seq=${seq1}, got msgsDelta=${dbAfter1.msgs - before.msgs} seq=${dbAfter1.seqid}`);
  const bobAfter1 = bob.data.slice(bobStartIdx).filter(d => d.topic === g);
  assert(bobAfter1.length === 0, `expected Bob to have 0 broadcasts immediately after FAULTlost 500, got ${bobAfter1.length}`);

  // Before Alice retries, Carol sends the next message!
  const body2 = 'T04e-Carol插话消息';
  const rCarol = await carol.pub(g, body2, { [CMID]: cmid() });
  await sleep(400);

  const seq2 = seq1 + 1;
  assert(rCarol.code === 202 && !rCarol.params?.dup && rCarol.params?.seq === seq2,
    `expected Carol pub 202 seq=${seq2}, got ${JSON.stringify(rCarol)}`);

  // Bob stayed online the entire time without reconnecting -> must have received seq1 AND seq2, 1 copy each, smaller seq first!
  const bobGotBeforeRetry = bob.data.slice(bobStartIdx).filter(d => d.topic === g);
  const bobSeqs = bobGotBeforeRetry.map(d => d.seq);
  assert(
    bobGotBeforeRetry.length === 2 && bobSeqs[0] === seq1 && bobSeqs[1] === seq2,
    `expected Bob to receive [seq1=${seq1}, seq2=${seq2}] in order (1 each), got seqs=${JSON.stringify(bobSeqs)}`
  );

  // Now Alice retries with the same cmid -> must get 202 seq1 dup:true and produce NO further broadcast!
  const bobBeforeRetryIdx = bob.data.length;
  const rRetry = await alice.pub(g, body1, { [CMID]: id1 });
  await sleep(300);

  const bobAfterRetryExtra = bob.data.slice(bobBeforeRetryIdx).filter(d => d.topic === g);
  const finalDb = dbState(g, 'bob');
  const finalProtoUnread = await protoUnread(bob, g);

  assert(
    rRetry.code === 202 && rRetry.params?.seq === seq1 && rRetry.params?.dup === true,
    `expected Alice retry 202 seq=${seq1} dup=true, got ${JSON.stringify(rRetry)}`
  );
  assert(bobAfterRetryExtra.length === 0,
    `expected 0 extra broadcasts to Bob on Alice retry (already broadcast), got ${bobAfterRetryExtra.length}: ${JSON.stringify(bobAfterRetryExtra.map(d => d.seq))}`);
  assert(finalDb.msgs - before.msgs === 2 && finalDb.seqid === seq2,
    `expected 2 DB rows and seqid=${seq2}, got msgsDelta=${finalDb.msgs - before.msgs} seqid=${finalDb.seqid}`);
  assert(finalDb.unread - before.unread === 2 && finalProtoUnread - beforeProtoUnread === 2,
    `expected Bob unread delta=2 (1 per msg), got dbDelta=${finalDb.unread - before.unread} protoDelta=${finalProtoUnread - beforeProtoUnread}`);

  alice.close();
  bob.close();
  carol.close();
  return `topic=${g} first=500 carolSeq=${seq2} bobReceivedOrder=${bobSeqs.join(',')} aliceRetry=202(seq=${seq1},dup=true,extraBroadcast=0) dbRows=2 unread=+2`;
});

// T04e-2: FAULTlost- variant without Carol -> only Alice's retry triggers missed broadcast to online Bob!
await runCase('T04e_lost_retry_only', 'T04e (变体2) FAULTlost 无人插话，仅靠 Alice 同编号重试触发补广播给在线 Bob', async () => {
  const alice = await user('alice', BASE);
  const bob = await user('bob', BASE);
  await bob.sub('me', { get: { what: 'sub' } });

  const g = await group(alice, [bob], 'QA-T04e-RetryOnly');
  const before = dbState(g, 'bob');
  const beforeProtoUnread = await protoUnread(bob, g);
  const bobStartIdx = bob.data.length;

  const id1 = `FAULTlost-${cmid().slice(0, 20)}`;
  const body1 = 'T04e-仅重试触发补广播';
  const r1 = await alice.pub(g, body1, { [CMID]: id1 });
  await sleep(250);

  const seq1 = before.seqid + 1;
  assert(r1.code === 500, `expected 500 on FAULTlost initial send, got ${JSON.stringify(r1)}`);
  const bobAfter1 = bob.data.slice(bobStartIdx).filter(d => d.topic === g);
  assert(bobAfter1.length === 0, `expected Bob 0 broadcasts after FAULTlost 500, got ${bobAfter1.length}`);

  // No one else posts; Alice retries with the same cmid -> must return 202 seq1 dup:true AND trigger missed broadcast to Bob!
  const rRetry1 = await alice.pub(g, body1, { [CMID]: id1 });
  await sleep(350);

  const bobAfterRetry1 = bob.data.slice(bobStartIdx).filter(d => d.topic === g);
  assert(
    rRetry1.code === 202 && rRetry1.params?.seq === seq1 && rRetry1.params?.dup === true,
    `expected Alice retry1 202 seq=${seq1} dup=true, got ${JSON.stringify(rRetry1)}`
  );
  assert(
    bobAfterRetry1.length === 1 && bobAfterRetry1[0].seq === seq1 && bobAfterRetry1[0].content === body1,
    `expected Bob to receive exactly 1 re-broadcast for seq=${seq1}, got ${bobAfterRetry1.length} (${JSON.stringify(bobAfterRetry1.map(d => d.seq))})`
  );

  // A second retry must NOT broadcast again!
  const bobBeforeRetry2Idx = bob.data.length;
  const rRetry2 = await alice.pub(g, body1, { [CMID]: id1 });
  await sleep(250);
  const bobAfterRetry2Extra = bob.data.slice(bobBeforeRetry2Idx).filter(d => d.topic === g);
  assert(rRetry2.code === 202 && rRetry2.params?.seq === seq1 && rRetry2.params?.dup === true,
    `expected Alice retry2 202 seq=${seq1} dup=true, got ${JSON.stringify(rRetry2)}`);
  assert(bobAfterRetry2Extra.length === 0,
    `expected 0 broadcasts on second retry, got ${bobAfterRetry2Extra.length}`);

  const finalDb = dbState(g, 'bob');
  const finalProtoUnread = await protoUnread(bob, g);
  assert(finalDb.msgs - before.msgs === 1 && finalDb.seqid === seq1,
    `expected 1 DB row and seqid=${seq1}, got msgsDelta=${finalDb.msgs - before.msgs} seqid=${finalDb.seqid}`);
  assert(finalDb.unread - before.unread === 1 && finalProtoUnread - beforeProtoUnread === 1,
    `expected Bob unread delta=1, got dbDelta=${finalDb.unread - before.unread} protoDelta=${finalProtoUnread - beforeProtoUnread}`);

  alice.close();
  bob.close();
  return `topic=${g} first=500 retry1=202(seq=${seq1},dup=true,bobGot=1) retry2=202(extraBroadcast=0) dbRows=1 unread=+1`;
});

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
  console.log(`--- T04 Fault Summary: PASS=${pass} FAIL=${fail} ---`);
}

process.exit(results.some(r => r.status !== 'PASS') ? 1 : 0);
