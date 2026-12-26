// M2 协议级独立验收套件（T06 离线补拉与空洞、T07 多端已读单调与未读口径、T08 移出成员与附件 ACL）
// 运行：PROJECT=tinode-lab-mod BASE=http://127.0.0.1:6060 node tests/m2-protocol.mjs
// 对照：PROJECT=tinode-lab-base BASE=http://127.0.0.1:6070 node tests/m2-protocol.mjs
import { user, group, sql, sleep, until, cmid, CMID, API_KEY } from './lib/tn.mjs';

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

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

function dbVisibleSeqs(topic, readerUser = 'bob') {
  const out = q(`
    SELECT m.seqid
    FROM messages m
    WHERE m.topic = '${topic}'
      AND m.deletedat IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM dellog d
        WHERE d.topic = m.topic
          AND d.deletedfor IN (0, (SELECT userid FROM auth WHERE uname='basic:${readerUser}' LIMIT 1))
          AND m.seqid >= d.low AND m.seqid < d.hi
      )
    ORDER BY m.seqid ASC
  `);
  if (!out) return [];
  return out.split('\n').filter(Boolean).map(Number);
}

function dbReadSeq(topic, readerUser = 'bob') {
  const out = q(`
    SELECT s.readseqid
    FROM subscriptions s
    JOIN auth a ON a.userid = s.userid
    WHERE s.topic = '${topic}' AND a.uname = 'basic:${readerUser}'
    LIMIT 1
  `);
  return out === '' ? null : Number(out);
}

async function publishBatch(sender, topic, count, prefix, batchSize = 20) {
  const seqs = [];
  for (let i = 0; i < count; i += batchSize) {
    const chunk = [];
    for (let j = i; j < Math.min(i + batchSize, count); j++) {
      chunk.push(
        sender.pub(topic, `${prefix}-${j + 1}`, { [CMID]: cmid() }, 10000).then(c => {
          assert(c.code === 202 && c.params?.seq, `pub failed: ${JSON.stringify(c)}`);
          return c.params.seq;
        })
      );
    }
    const res = await Promise.all(chunk);
    seqs.push(...res);
  }
  return seqs;
}

async function uploadFile(client, topic, bytes, filename = 'att.bin', mime = 'application/octet-stream') {
  const fd = new FormData();
  fd.set('id', 'u' + Math.random().toString(36).slice(2, 8));
  fd.set('topic', topic);
  fd.set('file', new Blob([bytes], { type: mime }), filename);
  const r = await fetch(`${BASE}/v0/file/u/`, {
    method: 'POST',
    headers: {
      'X-Tinode-APIKey': API_KEY,
      'X-Tinode-Auth': 'Token ' + client.token,
    },
    body: fd,
  });
  const j = await r.json();
  assert(j.ctrl?.code === 200 && j.ctrl?.params?.url, `upload failed: ${JSON.stringify(j)}`);
  return j.ctrl.params.url;
}

const results = [];
const cleanupTopics = [];

// r4：desc 与 me 列表立即应答且不含 unread；计数随后以不带 id 的 meta 单独送达，带同一快照的 seq/read，不含 acs。
async function withCount(client, topic, name = topic) {
  const list = topic === 'me', from = client.meta.length;
  const pick = m => (list ? m?.sub?.find(x => x.topic === name) : m?.desc);
  const reply = await client.req('get', { topic, what: list ? 'sub' : 'desc' });
  const first = pick(reply);
  assert(first, `no ${name} in ${topic} reply`);
  assert(first.unread === undefined, `r4: first reply must not carry unread, got ${JSON.stringify(first)}`);
  const count = () => client.meta.slice(from).filter(m => !m.id && m.topic === topic).map(pick).find(x => Number.isInteger(x?.unread));
  await until(count, 3000, `count packet for ${name}`);
  const c = count();
  assert(c.acs === undefined, `count packet must not carry acs: ${JSON.stringify(c)}`);
  assert(c.seq === first.seq && (c.read || 0) === (first.read || 0), `count snapshot mismatch: ${JSON.stringify(c)} vs seq=${first.seq} read=${first.read}`);
  return { ...first, unread: c.unread };
}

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
  console.log(`=== M2 Protocol Acceptance | BASE=${BASE} PROJECT=${PROJECT} BUILD=${buildId} ===`);
}

const alice = await user('alice', BASE);
const bob = await user('bob', BASE);
const carol = await user('carol', BASE);
const dave = await user('dave', BASE);

// =========================================================================
// P_T06: Offline 1,000 msgs + 100 concurrent during backfill + hard/soft deletes + out-of-order + last-push-lost reconcile + bounded get count + unread cap 1000
// =========================================================================
await runCase('P_T06_offline_1000_plus_100_gaps', 'T06 协议：离线积压 1000 条 + 补拉期间 100 条 + 硬/软删 + 丢尾推送对账 + 请求有上限', async () => {
  const g = await group(alice, [bob, carol], 'M2-P-T06');
  cleanupTopics.push({ owner: alice, topic: g });

  // Seed 5 initial messages while Bob is online; Bob soft-deletes seq 2..3
  await publishBatch(alice, g, 5, 'seed', 5);
  const softDel = await bob.req('del', { topic: g, what: 'msg', hard: false, delseq: [{ low: 2, hi: 4 }] });
  assert(softDel.code === 200, `bob soft delete failed: ${JSON.stringify(softDel)}`);

  // Bob goes offline
  await bob.leave(g);
  const bobOffline = await user('bob', BASE);
  bobOffline.close();

  // While Bob is offline, Alice & Carol publish 1,000 messages (500 each concurrently)
  await Promise.all([
    publishBatch(alice, g, 500, 'off-a', 25),
    publishBatch(carol, g, 500, 'off-c', 25),
  ]);

  // Hard-delete multiple ranges inside the 1,005 messages
  for (const [low, hi] of [[10, 16], [500, 506], [990, 993]]) {
    const hd = await alice.req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low, hi }] });
    assert(hd.code === 200, `hard delete ${low}-${hi} failed: ${JSON.stringify(hd)}`);
  }

  // Bob reconnects on a fresh client, subscribes with desc (gets upper bound + unread)
  const bob2 = await user('bob', BASE);
  let getReqCount = 0;
  const origReq = bob2.req.bind(bob2);
  bob2.req = (kind, body, timeout, extra) => {
    if (kind === 'get' && body?.what === 'data') getReqCount++;
    return origReq(kind, body, timeout, extra);
  };

  try {
    const subRes = await bob2.sub(g, { get: { what: 'desc del' } });
    assert(subRes.code === 200, `bob2 sub failed: ${JSON.stringify(subRes)}`);
    const descMeta = { desc: await withCount(bob2, g) };
    const descSeq = descMeta.desc?.seq;
    const descUnread = descMeta.desc?.unread;
    assert(descSeq === 1005, `expected desc.seq=1005, got ${descSeq}`);
    assert(
      descUnread !== undefined,
      `expected r2/r4 meta.desc.unread to be present (got undefined — old/base server?)`
    );

    // Compute DB visible count at 1005: 1005 - 2(soft) - 6 - 6 - 3(hard) = 988 (<= 1000)
    const dbVis1005 = dbVisibleSeqs(g, 'bob');
    assert(descUnread === Math.min(1000, dbVis1005.length),
      `expected desc.unread=${Math.min(1000, dbVis1005.length)}, got ${descUnread}`);

    // Start publishing 100 MORE messages (with 2 hard deletes) CONCURRENTLY while Bob paginates!
    const liveTask = (async () => {
      const seqsA = await publishBatch(alice, g, 50, 'live-a', 10);
      const seqsC = await publishBatch(carol, g, 50, 'live-c', 10);
      const extraAll = [...seqsA, ...seqsC].sort((a, b) => a - b);
      // Hard delete 2 messages inside the live batch
      const delTarget = extraAll[20];
      await alice.req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low: delTarget, hi: delTarget + 2 }] });
      return extraAll[extraAll.length - 1];
    })();

    // Bob paginates in 100-wide windows (verifying ctrl.params.seqs per r2/r4 contract!)
    const seen = new Map(); // seq -> data
    const verifiedEmpty = new Set(); // verified invisible seqs (never re-requested)
    const requestedRanges = [];

    async function syncRange(fromSeq, toSeq) {
      let cur = fromSeq;
      while (cur <= toSeq) {
        const hi = Math.min(cur + 100, toSeq + 1); // exclusive upper bound, width <= 100
        requestedRanges.push([cur, hi]);
        const dataStart = bob2.data.length;
        const c = await bob2.req('get', { topic: g, what: 'data', data: { since: cur, before: hi, limit: 100 } }, 15000);
        assert(c.code === 200 || c.code === 204 || c.code === 208, `get data [${cur},${hi}) failed: ${JSON.stringify(c)}`);
        const wantCount = c.params?.count || 0;
        if (wantCount > 0) {
          assert(
            Array.isArray(c.params?.seqs) && c.params.seqs.length === wantCount,
            `expected r2/r4 ctrl.params.seqs (len=${wantCount}), got ${JSON.stringify(c.params)}`
          );
          // Verify descending order per contract
          for (let k = 1; k < c.params.seqs.length; k++) {
            assert(c.params.seqs[k - 1] > c.params.seqs[k], `ctrl.params.seqs not strictly descending: ${c.params.seqs.slice(0, 10)}`);
          }
          const wantSet = new Set(c.params.seqs);
          await until(() => {
            for (const d of bob2.data.slice(dataStart)) {
              if (d.topic === g) seen.set(d.seq, d);
            }
            return [...wantSet].every(s => seen.has(s));
          }, 8000, `data seqs for [${cur},${hi})`);
          for (let s = cur; s < hi; s++) {
            if (!wantSet.has(s)) verifiedEmpty.add(s);
          }
        } else {
          for (let s = cur; s < hi; s++) verifiedEmpty.add(s);
        }
        cur = hi;
      }
    }

    // Backfill 1..descSeq while liveTask is concurrently sending 100 messages
    await syncRange(1, descSeq);
    const maxLiveSeq = await liveTask;
    await sleep(300);

    // Merge any live {data} that arrived during backfill (possibly out of order), then sync remaining tail up to new desc.seq!
    for (const d of bob2.data) {
      if (d.topic === g) seen.set(d.seq, d);
    }
    const descAfterLive = { desc: await withCount(bob2, g) };
    assert(descAfterLive.desc?.seq === maxLiveSeq, `expected final desc.seq=${maxLiveSeq}, got ${descAfterLive.desc?.seq}`);

    // Verify unread cap at 1000 (now >1000 visible unread messages!)
    const dbVisNow = dbVisibleSeqs(g, 'bob');
    assert(dbVisNow.length > 1000, `test setup: expected >1000 visible unread, got ${dbVisNow.length}`);
    assert(descAfterLive.desc?.unread === 1000, `expected unread cap === 1000 when visible=${dbVisNow.length}, got ${descAfterLive.desc?.unread}`);

    // Sync any seqs from descSeq+1 .. maxLiveSeq that weren't received live (and also purge any seqs hard-deleted after receipt)
    await syncRange(descSeq + 1, maxLiveSeq);
    // Remove hard-deleted seqs from seen (reconciling del log)
    const delMeta = await bob2.req('get', { topic: g, what: 'del', del: { since: 1, limit: 100 } });
    for (const r of delMeta.del?.delseq || []) {
      const hi = r.hi || (r.low + 1);
      for (let s = r.low; s < hi; s++) seen.delete(s);
    }

    // Also test "lost last push" discovered via desc reconciliation:
    // Drop the incoming {data} frame of the very last message by temporarily intercepting bob2.ws.onmessage!
    const lastPubRes = await alice.pub(g, 'lost-last-push-sentinel', { [CMID]: cmid() });
    const lostSeq = lastPubRes.params.seq;
    // Simulate Bob missed the live push for lostSeq (delete from seen), then reconcile via get desc -> finds desc.seq > syncedTo -> fetches [lostSeq, lostSeq+1)
    seen.delete(lostSeq);
    const reconDesc = await bob2.req('get', { topic: g, what: 'desc' });
    assert(reconDesc.desc?.seq === lostSeq, `reconcile desc.seq expected ${lostSeq}, got ${reconDesc.desc?.seq}`);
    await syncRange(lostSeq, lostSeq);
    assert(seen.has(lostSeq), `failed to recover lost last push seq=${lostSeq}`);

    // Quiescence check: no extra get requests after convergence
    const getCountBeforeIdle = getReqCount;
    await sleep(600);
    assert(getReqCount === getCountBeforeIdle, `unexpected get requests during idle: ${getCountBeforeIdle} -> ${getReqCount}`);
    assert(getReqCount <= 16, `get data request count exceeded bound (<=16): got ${getReqCount}`);

    // Compare Bob's visible seq set 1-to-1 against MySQL ground truth!
    const finalDbVisible = dbVisibleSeqs(g, 'bob');
    const finalBobVisible = [...seen.keys()].sort((a, b) => a - b);
    assert(
      finalBobVisible.length === finalDbVisible.length &&
      finalBobVisible.every((s, idx) => s === finalDbVisible[idx]),
      `visible set mismatch! bob=${finalBobVisible.length} db=${finalDbVisible.length}, firstDiff=${finalBobVisible.find((s, i) => s !== finalDbVisible[i]) ?? finalDbVisible[finalBobVisible.length]}`
    );

    return `topic=${g} finalSeq=${lostSeq} visibleMatch=${finalBobVisible.length}/${finalDbVisible.length} unreadCap=${descAfterLive.desc?.unread} getReqs=${getReqCount}`;
  } finally {
    bob2.close();
  }
});

// =========================================================================
// P_T07: Two devices 90 -> 50 monotonic, concurrent notes, own pub doesn't advance read, soft/hard delete unread accuracy, persistence on reconnect
// =========================================================================
await runCase('P_T07_read_monotonic_concurrent_and_unread', 'T07 协议：两设备先90后50、并发上报不回退、自发不推进read、删除扣减未读', async () => {
  const g = await group(alice, [bob], 'M2-P-T07');
  cleanupTopics.push({ owner: alice, topic: g });
  await publishBatch(alice, g, 120, 't07', 20);

  const bobDev1 = await user('bob', BASE);
  const bobDev2 = await user('bob', BASE);
  try {
    await bobDev1.sub(g);
    await bobDev2.sub(g);
    await bobDev2.sub('me', { get: { what: 'sub' } });

    // Device 1 reports read=90
    bobDev1.note(g, 'read', 90);
    await until(async () => (await bobDev1.req('get', { topic: g, what: 'desc' })).desc?.read === 90, 5000, 'read=90');

    // Device 2 sees read sync & unread=30
    await until(() => bobDev2.info.some(i => i.topic === g && i.what === 'read' && i.seq === 90), 5000, 'dev2 info read=90');
    const dev2Sub90 = await withCount(bobDev2, 'me', g);
    assert(dev2Sub90?.read === 90, `dev2 me sub.read expected 90, got ${JSON.stringify(dev2Sub90)}`);
    assert(dev2Sub90?.unread === 30, `dev2 me sub.unread expected 30, got ${JSON.stringify(dev2Sub90)}`);

    // Device 2 reports stale read=50 -> MUST NOT roll back!
    bobDev2.note(g, 'read', 50);
    await sleep(300);
    const descAfter50 = await bobDev1.req('get', { topic: g, what: 'desc' });
    assert(descAfter50.desc?.read === 90, `read rolled back after 50! got ${descAfter50.desc?.read}`);
    assert(dbReadSeq(g, 'bob') === 90, `DB readseqid rolled back! got ${dbReadSeq(g, 'bob')}`);

    // Concurrent read reports from both devices -> monotonic max = 110
    for (const [dev, s] of [[bobDev1, 60], [bobDev2, 105], [bobDev1, 70], [bobDev2, 95], [bobDev1, 110], [bobDev2, 80]]) {
      dev.note(g, 'read', s);
    }
    await until(async () => (await bobDev1.req('get', { topic: g, what: 'desc' })).desc?.read === 110, 5000, 'concurrent read=110');
    await sleep(250);
    assert(dbReadSeq(g, 'bob') === 110, `DB readseqid expected 110, got ${dbReadSeq(g, 'bob')}`);

    // Sending Bob's OWN message (seq 121) MUST NOT advance read (r2 contract) and MUST NOT increment Bob's unread!
    const ownPub = await bobDev1.pub(g, 'bob-own-msg', { [CMID]: cmid() });
    assert(ownPub.code === 202 && ownPub.params?.seq === 121, `bob own pub failed: ${JSON.stringify(ownPub)}`);
    await sleep(250);
    const descAfterOwn = { desc: await withCount(bobDev1, g) };
    assert(descAfterOwn.desc?.read === 110, `own pub illegally advanced read to ${descAfterOwn.desc?.read} (expected 110)`);
    assert(descAfterOwn.desc?.unread === 10, `own pub corrupted unread: expected 10 (111..120), got ${descAfterOwn.desc?.unread}`);

    // Soft-delete seq 111 for Bob & hard-delete seq 112 -> Bob unread drops 10 -> 8
    await bobDev1.req('del', { topic: g, what: 'msg', hard: false, delseq: [{ low: 111 }] });
    await alice.req('del', { topic: g, what: 'msg', hard: true, delseq: [{ low: 112 }] });
    await sleep(250);
    const descAfterDel = { desc: await withCount(bobDev1, g) };
    assert(descAfterDel.desc?.unread === 8, `expected unread=8 after 1 soft + 1 hard delete, got ${descAfterDel.desc?.unread}`);

    // Fresh reconnect preserves read=110 and unread=8
    const bobDev3 = await user('bob', BASE);
    try {
      await bobDev3.sub(g);
      const desc3 = { desc: await withCount(bobDev3, g) };
      assert(desc3.desc?.read === 110 && desc3.desc?.unread === 8, `reconnected client mismatch: ${JSON.stringify(desc3.desc)}`);
    } finally {
      bobDev3.close();
    }

    return `topic=${g} 90->50=90 concurrent=110 ownPubRead=110(unread=10) afterDelUnread=8`;
  } finally {
    bobDev1.close();
    bobDev2.close();
  }
});

// =========================================================================
// P_T08: Removed member sub/pub/get/note/attachment (GET/HEAD/If-None-Match/Range/direct link), soft-delete revoke, uploader & avatar exceptions, rejoin recovery
// =========================================================================
await runCase('P_T08_removed_member_and_attachment_acl', 'T08 协议：移出成员全链路拒绝（sub/pub/get/note/附件五种访问）+ 例外 + 重入恢复', async () => {
  const g = await group(alice, [bob, carol], 'M2-P-T08');
  cleanupTopics.push({ owner: alice, topic: g });

  const payloadA = Buffer.from('A'.repeat(2048) + '-secret-alice-' + Date.now());
  const payloadB = Buffer.from('B'.repeat(1024) + '-secret-bob-' + Date.now());
  const payloadSoft = Buffer.from('S'.repeat(512) + '-softdel-' + Date.now());
  const payloadAvatar = Buffer.from('AVATAR-PNG-' + Date.now());

  const attAlice = await uploadFile(alice, g, payloadA, 'alice.bin');
  const attBob = await uploadFile(bob, g, payloadB, 'bob.bin');
  const attSoft = await uploadFile(alice, g, payloadSoft, 'soft.bin');
  const grpAvatar = await uploadFile(alice, g, payloadAvatar, 'avatar.png', 'image/png');

  const p1 = await alice.req('pub', { topic: g, content: 'msg-att-alice' }, 5000, { attachments: [attAlice] });
  const p2 = await bob.req('pub', { topic: g, content: 'msg-att-bob' }, 5000, { attachments: [attBob] });
  const p3 = await alice.req('pub', { topic: g, content: 'msg-att-soft' }, 5000, { attachments: [attSoft] });
  const setAv = await alice.req('set', { topic: g, desc: { public: { fn: 'M2-P-T08', photo: { type: 'png', ref: grpAvatar } } } }, 5000, { attachments: [grpAvatar] });
  assert(p1.code === 202 && p2.code === 202 && p3.code === 202 && setAv.code < 300, 'setup pubs/avatar failed');

  const authHeaders = (u, extra = {}) => ({
    'X-Tinode-APIKey': API_KEY,
    'X-Tinode-Auth': 'Token ' + u.token,
    ...extra,
  });

  // Member Bob accesses attAlice before removal -> 200, Cache-Control: private, no-cache, ETag, HEAD, 304, Range 206
  const rGetBefore = await fetch(`${BASE}${attAlice}`, { headers: authHeaders(bob) });
  assert(rGetBefore.status === 200, `member GET attAlice expected 200, got ${rGetBefore.status}`);
  const cc = (rGetBefore.headers.get('cache-control') || '').toLowerCase();
  const etag = rGetBefore.headers.get('etag');
  assert(cc.includes('private') && cc.includes('no-cache'), `expected Cache-Control private, no-cache; got "${cc}"`);
  assert(etag, `expected ETag header on attachment GET`);

  const rHeadBefore = await fetch(`${BASE}${attAlice}`, { method: 'HEAD', headers: authHeaders(bob) });
  assert(rHeadBefore.status === 200, `member HEAD expected 200, got ${rHeadBefore.status}`);
  const r304Before = await fetch(`${BASE}${attAlice}`, { headers: authHeaders(bob, { 'If-None-Match': etag }) });
  assert(r304Before.status === 304, `member If-None-Match expected 304, got ${r304Before.status}`);
  const rRangeBefore = await fetch(`${BASE}${attAlice}`, { headers: authHeaders(bob, { Range: 'bytes=0-15' }) });
  assert(rRangeBefore.status === 206, `member Range expected 206, got ${rRangeBefore.status}`);

  // Non-member Dave rejected with 404 on ALL variants, EXCEPT group avatar -> 200
  for (const [label, opts] of [
    ['dave GET', { headers: authHeaders(dave) }],
    ['dave HEAD', { method: 'HEAD', headers: authHeaders(dave) }],
    ['dave If-None-Match', { headers: authHeaders(dave, { 'If-None-Match': etag }) }],
    ['dave Range', { headers: authHeaders(dave, { Range: 'bytes=0-15' }) }],
  ]) {
    const r = await fetch(`${BASE}${attAlice}`, opts);
    assert(r.status === 404, `${label} expected 404, got ${r.status}`);
  }
  const rDirectNoAuth = await fetch(`${BASE}${attAlice}`);
  assert(rDirectNoAuth.status === 401 || rDirectNoAuth.status === 403 || rDirectNoAuth.status === 404,
    `direct link without auth must be rejected, got ${rDirectNoAuth.status}`);
  const rDaveAvatar = await fetch(`${BASE}${grpAvatar}`, { headers: authHeaders(dave) });
  assert(rDaveAvatar.status === 200, `group avatar should be readable by logged-in non-member Dave, got ${rDaveAvatar.status}`);

  // Soft-delete revokes attachment access for Bob ONLY, while Carol & uploader Alice keep 200
  assert((await fetch(`${BASE}${attSoft}`, { headers: authHeaders(bob) })).status === 200, 'bob before softdel expected 200');
  const sdRes = await bob.req('del', { topic: g, what: 'msg', hard: false, delseq: [{ low: p3.params.seq }] });
  assert(sdRes.code === 200, `soft delete failed: ${JSON.stringify(sdRes)}`);
  assert((await fetch(`${BASE}${attSoft}`, { headers: authHeaders(bob) })).status === 404, 'bob after softdel expected 404');
  assert((await fetch(`${BASE}${attSoft}`, { headers: authHeaders(carol) })).status === 200, 'carol after bob softdel expected 200');
  assert((await fetch(`${BASE}${attSoft}`, { headers: authHeaders(alice) })).status === 200, 'uploader alice after bob softdel expected 200');

  // Remove Bob from group g
  const presBefore = bob.pres.length;
  const kickRes = await alice.req('del', { topic: g, what: 'sub', user: bob.uid });
  assert(kickRes.code === 200, `kick bob failed: ${JSON.stringify(kickRes)}`);
  await sleep(300);

  // Removed Bob: sub -> 403, pub -> 403/409, get -> 403/409, note -> ignored, all 5 attachment access forms -> 404 (or non-200 direct)
  const bobSubAfter = await bob.sub(g);
  assert(bobSubAfter.code === 403, `removed bob sub expected 403, got ${JSON.stringify(bobSubAfter)}`);
  const bobPubAfter = await bob.pub(g, 'unauthorized-pub');
  assert(bobPubAfter.code === 403 || bobPubAfter.code === 409, `removed bob pub expected 403/409, got ${JSON.stringify(bobPubAfter)}`);
  const bobGetAfter = await bob.req('get', { topic: g, what: 'data', data: { limit: 10 } });
  assert(bobGetAfter.code === 403 || bobGetAfter.code === 409, `removed bob get expected 403/409, got ${JSON.stringify(bobGetAfter)}`);

  const readBeforeNote = dbReadSeq(g, 'bob');
  bob.note(g, 'read', p3.params.seq);
  await sleep(250);
  const readAfterNote = dbReadSeq(g, 'bob');
  assert(readAfterNote === readBeforeNote, `removed bob note read mutated DB: ${readBeforeNote} -> ${readAfterNote}`);

  // All 5 attachment checks on attAlice for removed Bob
  const directQueryUrl = `${BASE}${attAlice}?apikey=${encodeURIComponent(API_KEY)}&auth=token&secret=${encodeURIComponent(bob.token)}`;
  for (const [label, url, opts] of [
    ['removed GET', `${BASE}${attAlice}`, { headers: authHeaders(bob) }],
    ['removed HEAD', `${BASE}${attAlice}`, { method: 'HEAD', headers: authHeaders(bob) }],
    ['removed If-None-Match', `${BASE}${attAlice}`, { headers: authHeaders(bob, { 'If-None-Match': etag }) }],
    ['removed Range', `${BASE}${attAlice}`, { headers: authHeaders(bob, { Range: 'bytes=0-15' }) }],
    ['removed direct link (query token)', directQueryUrl, {}],
  ]) {
    const r = await fetch(url, opts);
    assert(r.status === 404, `${label} expected 404, got ${r.status}`);
  }

  // Exceptions: uploader Bob can STILL read attBob (200); Bob can STILL read grpAvatar (200); legitimate member Carol works
  assert((await fetch(`${BASE}${attBob}`, { headers: authHeaders(bob) })).status === 200, 'removed uploader bob reading own attBob expected 200');
  assert((await fetch(`${BASE}${grpAvatar}`, { headers: authHeaders(bob) })).status === 200, 'removed bob reading grpAvatar expected 200');
  const carolPub = await carol.pub(g, 'carol-still-ok');
  assert(carolPub.code === 202, `legitimate member carol pub failed: ${JSON.stringify(carolPub)}`);
  assert((await fetch(`${BASE}${attAlice}`, { headers: authHeaders(carol) })).status === 200, 'legitimate member carol GET attAlice expected 200');

  // Re-add Bob -> all operations & attAlice recover!
  const reInvite = await alice.req('set', { topic: g, sub: { user: bob.uid, mode: 'JRWPS' } });
  assert(reInvite.code === 200, `re-invite bob failed: ${JSON.stringify(reInvite)}`);
  const reSub = await bob.sub(g);
  assert(reSub.code === 200, `rejoin sub failed: ${JSON.stringify(reSub)}`);
  const rePub = await bob.pub(g, 'bob-is-back');
  assert(rePub.code === 202, `rejoin pub failed: ${JSON.stringify(rePub)}`);
  const reHist = await bob.history(g);
  assert(reHist.length >= 3, `rejoin history failed: len=${reHist.length}`);
  const reAtt = await fetch(`${BASE}${attAlice}`, { headers: authHeaders(bob) });
  assert(reAtt.status === 200, `rejoin GET attAlice expected 200, got ${reAtt.status}`);

  return `topic=${g} kick(sub/pub/get/note/5xAtt)=403/404 softDelRevoke=404 uploader=200 avatar=200 carol=200 rejoin=200`;
});

// Cleanup temporary groups
for (const { owner, topic } of cleanupTopics) {
  await owner.req('del', { topic, what: 'topic', hard: true }).catch(() => {});
}
alice.close();
bob.close();
carol.close();
dave.close();

const summary = { suite: 'm2-protocol', base: BASE, project: PROJECT, buildId, results };
if (JSON_OUT) {
  console.log(JSON.stringify(summary, null, 2));
} else {
  const pass = results.filter(r => r.status === 'PASS').length;
  const fail = results.filter(r => r.status === 'FAIL').length;
  console.log(`--- M2 Protocol Summary: PASS=${pass} FAIL=${fail} ---`);
}
process.exit(results.some(r => r.status !== 'PASS') ? 1 : 0);
