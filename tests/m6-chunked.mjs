// M6 真实环境端到端验证：64 MiB 文件、4 MiB 分片、断线续传（请求计数证明只补缺块）、
// 内容摘要一致、并发完成、权限与移出检查、请求体上限、集群跨节点分片与完成。
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { API_KEY, user, group } from './lib/tn.mjs';

const BASE = process.env.BASE || 'http://127.0.0.1:6060';
const NODES = (process.env.NODES || BASE).split(',').map(s => s.trim()).filter(Boolean);
const IS_CLUSTER = NODES.length > 1;
const TOTAL_SIZE = 64 * 1024 * 1024; // 64 MiB
const CHUNK_SIZE = 4 * 1024 * 1024;  // 4 MiB
const TOTAL_CHUNKS = TOTAL_SIZE / CHUNK_SIZE; // 16

const t0 = Date.now();
const elapsed = () => `${((Date.now() - t0) / 1000).toFixed(1)}s`;

function authHeaders(u, extra = {}) {
  return {
    'X-Tinode-APIKey': API_KEY,
    'X-Tinode-Auth': 'Token ' + u.token,
    ...extra,
  };
}

function sha256Hex(buf) {
  return createHash('sha256').update(buf).digest('hex');
}

async function reqJSON(base, path, opts = {}) {
  const res = await fetch(base + path, opts);
  let json = null;
  const ct = res.headers.get('content-type') || '';
  if (ct.includes('application/json')) {
    json = await res.json();
  }
  return { status: res.status, ctrl: json?.ctrl, raw: json };
}

async function downloadAndHash(base, url, u) {
  const res = await fetch(base + url, { headers: authHeaders(u) });
  if (res.status !== 200) {
    await res.body?.cancel();
    return { status: res.status, size: 0, sha256: '' };
  }
  const hash = createHash('sha256');
  let size = 0;
  for await (const chunk of res.body) {
    hash.update(chunk);
    size += chunk.length;
  }
  return { status: res.status, size, sha256: hash.digest('hex') };
}

// Generate deterministic 64 MiB buffer where every 4 MiB chunk is distinct.
function build64MiBPayload() {
  const buf = Buffer.allocUnsafe(TOTAL_SIZE);
  const wholeHash = createHash('sha256');
  const chunkHashes = [];
  for (let i = 0; i < TOTAL_CHUNKS; i++) {
    const start = i * CHUNK_SIZE;
    const slice = buf.subarray(start, start + CHUNK_SIZE);
    // Fill with a repeating 1 KiB pattern unique per chunk index.
    const block = Buffer.alloc(1024);
    for (let j = 0; j < block.length; j += 4) {
      block.writeUInt32BE(((i + 1) * 2654435761 + j) >>> 0, j);
    }
    for (let off = 0; off < CHUNK_SIZE; off += 1024) {
      block.copy(slice, off);
    }
    chunkHashes.push(sha256Hex(slice));
    wholeHash.update(slice);
  }
  return { buf, wholeSha: wholeHash.digest('hex'), chunkHashes };
}

console.log(`[M6] mode=${IS_CLUSTER ? `cluster(${NODES.length} nodes)` : 'single'} base=${BASE}`);

// 1. Connect users and verify {hi} advertises maxChunkedFileSize = 64 MiB.
const alice = await user('alice', BASE);
const bob = await user('bob', BASE);
const carol = await user('carol', BASE);

// Check handshake directly on a fresh client to verify maxChunkedFileSize param.
const { Client } = await import('./lib/tn.mjs');
const hiProbe = new Client(BASE, 'hi-probe');
const hiCtrl = await hiProbe.connect();
hiProbe.close();
assert.equal(hiCtrl.params?.maxChunkedFileSize, TOTAL_SIZE, `expected maxChunkedFileSize=${TOTAL_SIZE}, got ${JSON.stringify(hiCtrl.params)}`);
console.log(`[M6 ${elapsed()}] {hi} maxChunkedFileSize=${hiCtrl.params.maxChunkedFileSize} OK`);

const topic = await group(alice, [bob], 'M6-Chunked-Test');
console.log(`[M6 ${elapsed()}] created group ${topic}`);

// 2. Build 64 MiB file & checksums.
const { buf, wholeSha, chunkHashes } = build64MiBPayload();
console.log(`[M6 ${elapsed()}] generated 64 MiB payload (${TOTAL_CHUNKS} chunks)`);

// 3. Create session (201), idempotent repeat (200), conflicting repeat (409).
const key = randomUUID();
const createPayload = {
  topic,
  name: 'payload-64m.bin',
  size: TOTAL_SIZE,
  mime: 'application/octet-stream',
  sha256: wholeSha,
  key,
};
const c1 = await reqJSON(NODES[0], '/v0/file/chunked/', {
  method: 'POST',
  headers: authHeaders(alice, { 'Content-Type': 'application/json' }),
  body: JSON.stringify(createPayload),
});
assert.equal(c1.status, 201, `create want 201, got ${c1.status} ${JSON.stringify(c1.ctrl)}`);
const uploadId = c1.ctrl.params.id;
assert.equal(c1.ctrl.params.chunk_size, CHUNK_SIZE);
assert.equal(c1.ctrl.params.chunks, TOTAL_CHUNKS);
assert.deepEqual(c1.ctrl.params.received, []);
assert.equal(c1.ctrl.params.state, 'uploading');

const cDup = await reqJSON(NODES[NODES.length - 1], '/v0/file/chunked/', {
  method: 'POST',
  headers: authHeaders(alice, { 'Content-Type': 'application/json' }),
  body: JSON.stringify(createPayload),
});
assert.equal(cDup.status, 200, `idempotent create want 200, got ${cDup.status}`);
assert.equal(cDup.ctrl.params.id, uploadId);

const cConflict = await reqJSON(NODES[0], '/v0/file/chunked/', {
  method: 'POST',
  headers: authHeaders(alice, { 'Content-Type': 'application/json' }),
  body: JSON.stringify({ ...createPayload, name: 'different.bin' }),
});
assert.equal(cConflict.status, 409, `conflict create want 409, got ${cConflict.status}`);

// 4. Phase 1: Upload first 9 chunks (0..8), round-robin across nodes in cluster mode.
const SPLIT = 9;
let phase1Puts = 0;
const nodeHits = new Map();
for (let i = 0; i < SPLIT; i++) {
  const target = NODES[i % NODES.length];
  nodeHits.set(target, (nodeHits.get(target) || 0) + 1);
  const chunk = buf.subarray(i * CHUNK_SIZE, (i + 1) * CHUNK_SIZE);
  const r = await reqJSON(target, `/v0/file/chunked/${uploadId}/${i}`, {
    method: 'PUT',
    headers: authHeaders(alice, { 'X-Chunk-SHA256': chunkHashes[i] }),
    body: chunk,
  });
  assert.equal(r.status, 200, `phase1 PUT chunk ${i} on ${target} failed: ${r.status} ${JSON.stringify(r.ctrl)}`);
  phase1Puts++;
}
console.log(`[M6 ${elapsed()}] phase1 uploaded ${phase1Puts} chunks (0..${SPLIT - 1}), node distribution=${JSON.stringify([...nodeHits.entries()])}`);

// Verify duplicate chunk -> 200, conflicting chunk -> 409, wrong sha -> 422, other user -> 404.
{
  const c0 = buf.subarray(0, CHUNK_SIZE);
  const rDup = await reqJSON(NODES[1 % NODES.length], `/v0/file/chunked/${uploadId}/0`, {
    method: 'PUT',
    headers: authHeaders(alice, { 'X-Chunk-SHA256': chunkHashes[0] }),
    body: c0,
  });
  assert.equal(rDup.status, 200, `duplicate chunk want 200, got ${rDup.status}`);

  const bad = Buffer.from(c0);
  bad[0] ^= 0xff;
  const rConf = await reqJSON(NODES[1 % NODES.length], `/v0/file/chunked/${uploadId}/0`, {
    method: 'PUT',
    headers: authHeaders(alice, { 'X-Chunk-SHA256': sha256Hex(bad) }),
    body: bad,
  });
  assert.equal(rConf.status, 409, `conflicting chunk want 409, got ${rConf.status}`);

  const rBadSha = await reqJSON(NODES[0], `/v0/file/chunked/${uploadId}/9`, {
    method: 'PUT',
    headers: authHeaders(alice, { 'X-Chunk-SHA256': chunkHashes[0] }),
    body: buf.subarray(9 * CHUNK_SIZE, 10 * CHUNK_SIZE),
  });
  assert.equal(rBadSha.status, 422, `wrong chunk sha want 422, got ${rBadSha.status}`);

  const rOther = await reqJSON(NODES[0], `/v0/file/chunked/${uploadId}`, {
    method: 'GET',
    headers: authHeaders(carol),
  });
  assert.equal(rOther.status, 404, `other user GET want 404, got ${rOther.status}`);
}

// 5. Simulate disconnect & reconnect: query GET /<id> on a different node, prove missing chunks,
//    then upload ONLY missing chunks (counted by resumePuts === 7).
const progressNode = NODES[2 % NODES.length];
const prog = await reqJSON(progressNode, `/v0/file/chunked/${uploadId}`, {
  method: 'GET',
  headers: authHeaders(alice),
});
assert.equal(prog.status, 200, `GET progress want 200, got ${prog.status}`);
const receivedSet = new Set(prog.ctrl.params.received);
assert.equal(receivedSet.size, SPLIT, `expected ${SPLIT} received chunks, got ${prog.ctrl.params.received}`);

// Incomplete complete -> 409 with missing:[9..15].
const incomplete = await reqJSON(progressNode, `/v0/file/chunked/${uploadId}/complete`, {
  method: 'POST',
  headers: authHeaders(alice),
});
assert.equal(incomplete.status, 409, `incomplete complete want 409, got ${incomplete.status}`);
assert.deepEqual(incomplete.ctrl.params.missing, [9, 10, 11, 12, 13, 14, 15]);

let resumePuts = 0;
const resumeUploadedIndices = [];
for (let i = 0; i < TOTAL_CHUNKS; i++) {
  if (receivedSet.has(i)) continue; // Resume skips already received chunks!
  const target = NODES[i % NODES.length];
  nodeHits.set(target, (nodeHits.get(target) || 0) + 1);
  const chunk = buf.subarray(i * CHUNK_SIZE, (i + 1) * CHUNK_SIZE);
  const r = await reqJSON(target, `/v0/file/chunked/${uploadId}/${i}`, {
    method: 'PUT',
    headers: authHeaders(alice, { 'X-Chunk-SHA256': chunkHashes[i] }),
    body: chunk,
  });
  assert.equal(r.status, 200, `resume PUT chunk ${i} on ${target} failed: ${r.status}`);
  resumePuts++;
  resumeUploadedIndices.push(i);
}
assert.equal(resumePuts, TOTAL_CHUNKS - SPLIT, `resume must upload only ${TOTAL_CHUNKS - SPLIT} missing chunks, sent ${resumePuts}`);
assert.equal(phase1Puts + resumePuts, TOTAL_CHUNKS, `total fresh PUTs must equal ${TOTAL_CHUNKS}`);
console.log(`[M6 ${elapsed()}] resumed after disconnect: uploaded only ${resumePuts} missing chunks (${resumeUploadedIndices.join(',')}), total fresh PUTs=${phase1Puts + resumePuts}/${TOTAL_CHUNKS}`);

// 6. Complete on a different node than the last chunk's node (and test concurrent completes across nodes!).
const lastChunkNode = NODES[(TOTAL_CHUNKS - 1) % NODES.length];
const completeNode = NODES.find(n => n !== lastChunkNode) || NODES[0];
const concurrentCompletes = await Promise.all(
  Array.from({ length: 6 }, (_, idx) => {
    const target = idx === 0 ? completeNode : NODES[idx % NODES.length];
    return reqJSON(target, `/v0/file/chunked/${uploadId}/complete`, {
      method: 'POST',
      headers: authHeaders(alice),
    });
  })
);
for (const r of concurrentCompletes) {
  assert.equal(r.status, 200, `concurrent complete failed: ${r.status} ${JSON.stringify(r.ctrl)}`);
  assert.equal(r.ctrl.params.size, TOTAL_SIZE);
}
const finalURL = concurrentCompletes[0].ctrl.params.url;
assert.ok(finalURL && finalURL.startsWith('/v0/file/s/'), `unexpected url ${finalURL}`);
for (const r of concurrentCompletes) {
  assert.equal(r.ctrl.params.url, finalURL, 'concurrent completes returned different URLs');
}
console.log(`[M6 ${elapsed()}] complete OK on ${completeNode} (6 concurrent requests all returned ${finalURL})`);

// DELETE after complete -> 409.
const delDone = await reqJSON(BASE, `/v0/file/chunked/${uploadId}`, {
  method: 'DELETE',
  headers: authHeaders(alice),
});
assert.equal(delDone.status, 409, `DELETE completed want 409, got ${delDone.status}`);

// 7. Download completed 64 MiB file and verify SHA-256!
const dlAlice = await downloadAndHash(BASE, finalURL, alice);
assert.equal(dlAlice.status, 200);
assert.equal(dlAlice.size, TOTAL_SIZE);
assert.equal(dlAlice.sha256, wholeSha, 'downloaded 64 MiB SHA-256 mismatch');
console.log(`[M6 ${elapsed()}] alice download 64 MiB SHA-256 verified OK`);

// 8. Attachment permissions: non-member Carol 404; unlinked Bob 404; linked Bob 200; evicted Bob 404!
const dlCarol = await downloadAndHash(BASE, finalURL, carol);
assert.equal(dlCarol.status, 404, `carol download want 404, got ${dlCarol.status}`);

const dlBobBefore = await downloadAndHash(BASE, finalURL, bob);
assert.equal(dlBobBefore.status, 404, `bob unlinked download want 404, got ${dlBobBefore.status}`);

const pub = await alice.req('pub', {
  topic,
  noecho: false,
  content: { txt: '64MiB attachment', ent: [{ tp: 'EX', data: { mime: 'application/octet-stream', name: 'payload-64m.bin', val: finalURL, size: TOTAL_SIZE } }] },
  head: { mime: 'text/x-drafty', 'x-im-cmid': randomUUID() },
}, 10000, { attachments: [finalURL] });
assert.equal(pub.code, 202, `pub with attachment failed: ${JSON.stringify(pub)}`);

// Download via HEAD/GET as Bob (member) -> 200 and verify hash!
const dlBobAfter = await downloadAndHash(BASE, finalURL, bob);
assert.equal(dlBobAfter.status, 200, `bob linked download want 200, got ${dlBobAfter.status}`);
assert.equal(dlBobAfter.sha256, wholeSha);

// 9. Eviction during chunked upload: Bob starts upload, uploads chunk 0, Alice removes Bob -> complete 403 & old file download 404!
const small = Buffer.from('bob-small-chunked-file');
const bobSession = await reqJSON(BASE, '/v0/file/chunked/', {
  method: 'POST',
  headers: authHeaders(bob, { 'Content-Type': 'application/json' }),
  body: JSON.stringify({
    topic,
    name: 'bob.txt',
    size: small.length,
    mime: 'text/plain',
    sha256: sha256Hex(small),
    key: randomUUID(),
  }),
});
assert.equal(bobSession.status, 201);
const bobUpId = bobSession.ctrl.params.id;
const bobPut = await reqJSON(BASE, `/v0/file/chunked/${bobUpId}/0`, {
  method: 'PUT',
  headers: authHeaders(bob, { 'X-Chunk-SHA256': sha256Hex(small) }),
  body: small,
});
assert.equal(bobPut.status, 200);

// Alice removes Bob from the group.
const kick = await alice.req('del', { topic, what: 'sub', user: bob.uid });
assert.equal(kick.code, 200, `kick bob failed: ${JSON.stringify(kick)}`);

const bobComp = await reqJSON(BASE, `/v0/file/chunked/${bobUpId}/complete`, {
  method: 'POST',
  headers: authHeaders(bob),
});
assert.equal(bobComp.status, 403, `evicted bob complete want 403, got ${bobComp.status}`);

const dlBobEvicted = await downloadAndHash(BASE, finalURL, bob);
assert.equal(dlBobEvicted.status, 404, `evicted bob download want 404, got ${dlBobEvicted.status}`);
console.log(`[M6 ${elapsed()}] permissions & eviction checks OK (403 on complete, 404 on download)`);

// 10. Cancel unfinished session -> 200, repeat cancel -> 200.
const cancel1 = await reqJSON(BASE, `/v0/file/chunked/${bobUpId}`, {
  method: 'DELETE',
  headers: authHeaders(bob),
});
assert.equal(cancel1.status, 200);
const cancel2 = await reqJSON(BASE, `/v0/file/chunked/${bobUpId}`, {
  method: 'DELETE',
  headers: authHeaders(bob),
});
assert.equal(cancel2.status, 200);

// 11. Request body size limits via BASE (4 MiB + 1 on chunked -> 413; in cluster/nginx, >1 MiB on non-upload -> 413).
{
  const sLimit = await reqJSON(BASE, '/v0/file/chunked/', {
    method: 'POST',
    headers: authHeaders(alice, { 'Content-Type': 'application/json' }),
    body: JSON.stringify({
      topic,
      name: 'limit.bin',
      size: CHUNK_SIZE,
      mime: 'application/octet-stream',
      sha256: chunkHashes[0],
      key: randomUUID(),
    }),
  });
  assert.equal(sLimit.status, 201);
  const limId = sLimit.ctrl.params.id;
  const overChunk = Buffer.alloc(CHUNK_SIZE + 1, 0x42);
  const rOver = await fetch(BASE + `/v0/file/chunked/${limId}/0`, {
    method: 'PUT',
    headers: authHeaders(alice, { 'X-Chunk-SHA256': chunkHashes[0] }),
    body: overChunk,
  });
  await rOver.body?.cancel();
  assert.equal(rOver.status, 413, `>4MiB chunk PUT want 413, got ${rOver.status}`);
  await reqJSON(BASE, `/v0/file/chunked/${limId}`, { method: 'DELETE', headers: authHeaders(alice) });

  if (IS_CLUSTER) {
    // Verify nginx did not enlarge body limit on non-upload endpoints (> 1 MiB -> 413).
    const rOtherLimit = await fetch(BASE + '/v0/channels/lp', {
      method: 'POST',
      headers: { 'X-Tinode-APIKey': API_KEY },
      body: Buffer.alloc(2 * 1024 * 1024, 0x61),
    });
    await rOtherLimit.body?.cancel();
    assert.equal(rOtherLimit.status, 413, `nginx non-upload >1MiB want 413, got ${rOtherLimit.status}`);
  }
}

alice.close();
bob.close();
carol.close();
console.log(`[M6 ${elapsed()}] ALL CHECKS PASSED!`);
