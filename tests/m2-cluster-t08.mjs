// M2 跨节点集群验收：跨节点 T08（移出成员后跨节点 sub/pub/get/note/附件五种访问全拒 + 例外 + 重入恢复）+ T07 重启后已读不回退
// 用法：PROJECT=im-qa PORT0=6481 node tests/m2-cluster-t08.mjs
import { execFileSync } from 'node:child_process';
import { user, group, sql, sleep, until, cmid, CMID, API_KEY } from './lib/tn.mjs';

const PROJECT = process.env.PROJECT || 'im-qa';
const PORT0 = Number(process.env.PORT0 || 6481);
const JSON_OUT = process.argv.includes('--json');
const nodeUrl = n => `http://127.0.0.1:${PORT0 + n}`;

async function getBuildId() {
  try {
    const r = await fetch(`${nodeUrl(0)}/build-id.txt`);
    if (r.ok) return (await r.text()).trim();
  } catch {}
  return 'unknown';
}

function q(query) {
  return sql(query, PROJECT);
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

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

async function uploadFile(baseUrl, client, topic, bytes, filename = 'att.bin', mime = 'application/octet-stream') {
  const fd = new FormData();
  fd.set('id', 'u' + Math.random().toString(36).slice(2, 8));
  fd.set('topic', topic);
  fd.set('file', new Blob([bytes], { type: mime }), filename);
  const r = await fetch(`${baseUrl}/v0/file/u/`, {
    method: 'POST',
    headers: { 'X-Tinode-APIKey': API_KEY, 'X-Tinode-Auth': 'Token ' + client.token },
    body: fd,
  });
  const j = await r.json();
  assert(j.ctrl?.code === 200 && j.ctrl?.params?.url, `upload on ${baseUrl} failed: ${JSON.stringify(j)}`);
  return j.ctrl.params.url;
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
  console.log(`=== M2 Cross-Node Cluster Acceptance | PROJECT=${PROJECT} PORTS=${PORT0}-${PORT0 + 2} BUILD=${buildId} ===`);
}

// =========================================================================
// C_T08: Cross-node T08 (Alice on node 0, Bob on node 1, Carol & Dave on node 2)
// =========================================================================
await runCase('C_T08_cross_node_eviction_and_attachments', 'T08 跨节点：节点0移出节点1成员，跨节点0/1/2全拒绝（sub/pub/get/note/附件五种访问）+ 例外 + 重入恢复', async () => {
  const alice = await user('alice', nodeUrl(0)); // node 0 (master of new group)
  const bob = await user('bob', nodeUrl(1));     // node 1
  const carol = await user('carol', nodeUrl(2)); // node 2
  const dave = await user('dave', nodeUrl(2));   // node 2
  const bobNode2 = await user('bob', nodeUrl(2)); // Bob also tested via node 2!

  const g = await group(alice, [bob, carol], 'M2-CLU-T08');
  try {
    const payloadA = Buffer.from('CLU-A'.repeat(400) + '-' + Date.now());
    const payloadB = Buffer.from('CLU-B'.repeat(200) + '-' + Date.now());
    const payloadAv = Buffer.from('CLU-AVATAR-' + Date.now());

    const attAlice = await uploadFile(nodeUrl(0), alice, g, payloadA, 'clu-alice.bin');
    const attBob = await uploadFile(nodeUrl(1), bob, g, payloadB, 'clu-bob.bin');
    const grpAvatar = await uploadFile(nodeUrl(0), alice, g, payloadAv, 'clu-av.png', 'image/png');

    const p1 = await alice.req('pub', { topic: g, content: 'clu-att-a' }, 5000, { attachments: [attAlice] });
    const p2 = await bob.req('pub', { topic: g, content: 'clu-att-b' }, 5000, { attachments: [attBob] });
    const setAv = await alice.req('set', { topic: g, desc: { public: { fn: 'M2-CLU-T08', photo: { type: 'png', ref: grpAvatar } } } }, 5000, { attachments: [grpAvatar] });
    assert(p1.code === 202 && p2.code === 202 && setAv.code < 300, 'setup cross-node pubs/avatar failed');

    const authHeaders = (u, extra = {}) => ({
      'X-Tinode-APIKey': API_KEY,
      'X-Tinode-Auth': 'Token ' + u.token,
      ...extra,
    });

    // Before kick: Bob reads attAlice across node 1 and node 2 -> 200, capture ETag; Dave on node 2 -> 404
    const rPre = await fetch(`${nodeUrl(1)}${attAlice}`, { headers: authHeaders(bob) });
    assert(rPre.status === 200, `pre-kick node1 GET expected 200, got ${rPre.status}`);
    const etag = rPre.headers.get('etag');
    assert(etag, 'expected ETag header');
    assert((await fetch(`${nodeUrl(2)}${attAlice}`, { headers: authHeaders(bobNode2) })).status === 200, 'pre-kick node2 GET expected 200');
    assert((await fetch(`${nodeUrl(2)}${attAlice}`, { headers: authHeaders(dave) })).status === 404, 'non-member dave node2 GET expected 404');
    assert((await fetch(`${nodeUrl(2)}${grpAvatar}`, { headers: authHeaders(dave) })).status === 200, 'non-member dave avatar node2 expected 200');

    // Alice (node 0) kicks Bob (node 1)
    const kick = await alice.req('del', { topic: g, what: 'sub', user: bob.uid });
    assert(kick.code === 200, `cross-node kick failed: ${JSON.stringify(kick)}`);
    await sleep(400);

    // Removed Bob on node 1 AND node 2: sub=403, pub=403/409, get=403/409, note ignored
    for (const [label, client] of [['node1', bob], ['node2', bobNode2]]) {
      const s = await client.sub(g);
      assert(s.code === 403, `removed bob ${label} sub expected 403, got ${JSON.stringify(s)}`);
      const p = await client.pub(g, 'bad-pub');
      assert(p.code === 403 || p.code === 409, `removed bob ${label} pub expected 403/409, got ${JSON.stringify(p)}`);
      const gd = await client.req('get', { topic: g, what: 'data', data: { limit: 10 } });
      assert(gd.code === 403 || gd.code === 409, `removed bob ${label} get expected 403/409, got ${JSON.stringify(gd)}`);
    }

    const readBefore = dbReadSeq(g, 'bob');
    bob.note(g, 'read', p2.params.seq);
    bobNode2.note(g, 'read', p2.params.seq);
    await sleep(300);
    assert(dbReadSeq(g, 'bob') === readBefore, `removed bob cross-node note read mutated DB`);

    // Removed Bob: ALL 5 attachment access forms on BOTH node 1 and node 2 -> 404!
    for (const [nLabel, base, client] of [['node1', nodeUrl(1), bob], ['node2', nodeUrl(2), bobNode2]]) {
      const directUrl = `${base}${attAlice}?apikey=${encodeURIComponent(API_KEY)}&auth=token&secret=${encodeURIComponent(client.token)}`;
      for (const [mLabel, url, opts] of [
        ['GET', `${base}${attAlice}`, { headers: authHeaders(client) }],
        ['HEAD', `${base}${attAlice}`, { method: 'HEAD', headers: authHeaders(client) }],
        ['If-None-Match', `${base}${attAlice}`, { headers: authHeaders(client, { 'If-None-Match': etag }) }],
        ['Range', `${base}${attAlice}`, { headers: authHeaders(client, { Range: 'bytes=0-15' }) }],
        ['direct-link', directUrl, {}],
      ]) {
        const r = await fetch(url, opts);
        assert(r.status === 404, `removed bob ${nLabel} ${mLabel} expected 404, got ${r.status}`);
      }
      // Uploader & avatar exceptions across nodes
      assert((await fetch(`${base}${attBob}`, { headers: authHeaders(client) })).status === 200, `uploader bob ${nLabel} attBob expected 200`);
      assert((await fetch(`${base}${grpAvatar}`, { headers: authHeaders(client) })).status === 200, `removed bob ${nLabel} grpAvatar expected 200`);
    }

    // Legitimate member Carol on node 2 still works!
    assert((await carol.pub(g, 'carol-clu-ok')).code === 202, 'carol cross-node pub failed');
    assert((await fetch(`${nodeUrl(2)}${attAlice}`, { headers: authHeaders(carol) })).status === 200, 'carol node2 GET attAlice expected 200');

    // Re-add Bob on node 0 -> Bob recovers on node 1 & node 2!
    assert((await alice.req('set', { topic: g, sub: { user: bob.uid, mode: 'JRWPS' } })).code === 200, 're-invite failed');
    assert((await bob.sub(g)).code === 200, 'rejoin node1 sub failed');
    assert((await bob.pub(g, 'bob-clu-back')).code === 202, 'rejoin node1 pub failed');
    assert((await fetch(`${nodeUrl(2)}${attAlice}`, { headers: authHeaders(bobNode2) })).status === 200, 'rejoin node2 GET attAlice expected 200');

    return `topic=${g} kick(node0->node1/2)=403/404 uploader=200 avatar=200 carol=200 rejoin=200`;
  } finally {
    await alice.req('del', { topic: g, what: 'topic', hard: true }).catch(() => {});
    alice.close();
    bob.close();
    carol.close();
    dave.close();
    bobNode2.close();
  }
});

// =========================================================================
// C_T07_restart: Read position 90 survives node restart and rejects stale 50 after restart
// =========================================================================
await runCase('C_T07_read_monotonic_across_node_restart', 'T07 重启验证：集群承载节点重启后已读 90 不丢失且上报 50 不回退', async () => {
  const alice = await user('alice', nodeUrl(2)); // node 2 hosts the group
  const bob = await user('bob', nodeUrl(0));
  const g = await group(alice, [bob], 'M2-CLU-T07-Restart');
  try {
    for (let i = 0; i < 100; i += 20) {
      await Promise.all(Array.from({ length: 20 }, (_, k) => alice.pub(g, `r-${i + k + 1}`, { [CMID]: cmid() })));
    }
    bob.note(g, 'read', 90);
    await until(async () => (await bob.req('get', { topic: g, what: 'desc' })).desc?.read === 90, 5000, 'pre-restart read=90');
    assert(dbReadSeq(g, 'bob') === 90, `pre-restart DB readseqid expected 90, got ${dbReadSeq(g, 'bob')}`);

    // Restart node 2 (hosting master!)
    alice.close();
    bob.close();
    execFileSync('docker', ['restart', '-t', '1', `${PROJECT}-tinode-2-1`], { stdio: 'pipe' });
    await until(async () => {
      try { return (await fetch(`${nodeUrl(2)}/build-id.txt`)).ok; } catch { return false; }
    }, 25000, 'node 2 restart ready');
    await sleep(1500);

    // Reconnect Bob on node 0 & node 2, verify read=90, send stale 50 -> must stay 90!
    const bobAfter = await user('bob', nodeUrl(0));
    try {
      await until(async () => (await bobAfter.sub(g).catch(() => ({}))).code === 200, 12000, 'sub after restart');
      const descAfter = await bobAfter.req('get', { topic: g, what: 'desc' });
      assert(descAfter.desc?.read === 90, `post-restart read expected 90, got ${JSON.stringify(descAfter.desc)}`);
      bobAfter.note(g, 'read', 50);
      await sleep(300);
      const descAfter50 = await bobAfter.req('get', { topic: g, what: 'desc' });
      assert(descAfter50.desc?.read === 90 && dbReadSeq(g, 'bob') === 90,
        `post-restart stale 50 rolled back read! desc=${descAfter50.desc?.read} db=${dbReadSeq(g, 'bob')}`);
      return `topic=${g} restarted=${PROJECT}-tinode-2-1 postRestartRead=90 afterStale50=90`;
    } finally {
      bobAfter.close();
    }
  } finally {
    const aliceClean = await user('alice', nodeUrl(0)).catch(() => null);
    if (aliceClean) {
      await aliceClean.sub(g).catch(() => {});
      await aliceClean.req('del', { topic: g, what: 'topic', hard: true }).catch(() => {});
      aliceClean.close();
    }
  }
});

const summary = { suite: 'm2-cluster-t08', project: PROJECT, port0: PORT0, buildId, results };
if (JSON_OUT) {
  console.log(JSON.stringify(summary, null, 2));
} else {
  const pass = results.filter(r => r.status === 'PASS').length;
  const fail = results.filter(r => r.status === 'FAIL').length;
  console.log(`--- M2 Cluster Summary: PASS=${pass} FAIL=${fail} ---`);
}
process.exit(results.some(r => r.status !== 'PASS') ? 1 : 0);
