/** @jest-environment node */
import { createHash, randomBytes } from 'node:crypto';
import { Sha256, hashFile } from './sha256.js';
import Transfers, { TransferError } from './transfers.js';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const MB = 1 << 20;
const settle = () => new Promise(resolve => setTimeout(resolve, 5));

beforeEach(() => {
  const tab = new Map();
  global.sessionStorage = {getItem: k => tab.get(k) ?? null, setItem: (k, v) => tab.set(k, v), removeItem: k => tab.delete(k), tab};
});
afterEach(() => { delete global.sessionStorage; });

test('hash agrees with the reference for all block boundaries', () => {
  for (const n of [0, 1, 55, 56, 57, 63, 64, 65, 119, 120, 128, 1000, 70000]) {
    const bytes = randomBytes(n), h = new Sha256();
    for (let at = 0; at < n; at += 37) h.update(bytes.subarray(at, at + 37));
    expect(h.hex()).toBe(sha(bytes));
  }
});

test('file and chunk hashes come from one pass', async () => {
  const bytes = randomBytes(5 * MB + 3);
  const {whole, chunks} = await hashFile(new Blob([bytes]), 2 * MB);
  expect(whole).toBe(sha(bytes));
  expect(chunks).toEqual([0, 2, 4].map(at => sha(bytes.subarray(at * MB, (at + 2) * MB))));
});

// An in-memory server which follows the contract.
function lab({chunk = MB} = {}) {
  const s = {sessions: new Map(), puts: [], completes: 0, active: 0, peak: 0, intercept: null, sent: [], seen: []};
  s.http = async (method, path, {body, headers, signal, onProgress} = {}) => {
    const [id, op] = path.split('/');
    const put = method === 'PUT' ? 1 : 0;
    s.active += put;
    s.peak = Math.max(s.peak, s.active);
    try {
      await new Promise(resolve => setTimeout(resolve));
      signal?.throwIfAborted();
      const failure = s.intercept?.(method, path);
      if (failure) throw failure;
      if (method === 'POST' && !id) {
        const spec = JSON.parse(body);
        let session = [...s.sessions.values()].find(x => x.spec.key === spec.key);
        if (!session) s.sessions.set('s' + s.sessions.size, session = {id: 's' + s.sessions.size, spec, parts: new Map()});
        return {id: session.id, state: session.state || 'uploading', url: session.url, chunk_size: chunk, received: [...session.parts.keys()].sort((a, b) => a - b)};
      }
      const session = s.sessions.get(id);
      if (!session) throw new TransferError(404);
      if (method === 'GET') return {id, state: session.state || 'uploading', url: session.url, chunk_size: chunk, received: [...session.parts.keys()]};
      if (method === 'DELETE') return s.sessions.delete(id) && {};
      if (method === 'PUT') {
        const bytes = Buffer.from(await body.arrayBuffer());
        if (sha(bytes) !== headers['X-Chunk-SHA256']) throw new TransferError(422);
        onProgress(bytes.length);
        s.puts.push(+op);
        session.parts.set(+op, bytes);
        return {};
      }
      s.completes++;
      const total = Math.ceil(session.spec.size / chunk);
      const missing = Array.from({length: total}, (_, n) => n).filter(n => !session.parts.has(n));
      if (missing.length) throw new TransferError(409, {missing});
      const bytes = Buffer.concat([...session.parts].sort((a, b) => a[0] - b[0]).map(p => p[1]));
      if (sha(bytes) !== session.spec.sha256) throw new TransferError(422);
      session.bytes = bytes;
      return {url: '/v0/file/s/' + id};
    } finally {
      s.active -= put;
    }
  };
  s.open = (extra = {}) => new Transfers({server: 'http://x', uid: 'usrA', http: s.http, changed: list => s.seen.push(list.map(e => e.state)),
    send: async e => { s.sent.push({cmid: e.cmid, url: e.url, topic: e.topic, reply: e.reply}); }, ...extra});
  return s;
}
const bytes = randomBytes(5 * MB + 100);
const file = (data = bytes, name = '方案.zip') => new File([data], name, {type: 'application/zip'});

test('an expired session is replaced, a completed one is not uploaded again', async () => {
  const s = lab(), t = s.open();
  s.intercept = method => method === 'POST' && s.puts.length === 6 ? new TransferError(410) : null;
  const old = t.add('grpA', file());
  await old.run;
  expect(old).toMatchObject({state: 'failed', error: 'expired'});
  s.intercept = null;
  await t.resume(old);
  expect(s.sent.length).toBe(1);

  s.puts.length = 0;
  s.intercept = method => method === 'PUT' && s.puts.length === 2 ? new TransferError(403) : null;
  const entry = t.add('grpA', file());
  await entry.run;
  expect(entry.state).toBe('failed');
  s.intercept = null;
  Object.assign(s.sessions.get(entry.id), {state: 'expired'});
  await t.resume(entry);
  expect(s.sent.length).toBe(2);

  s.puts.length = 0;
  s.intercept = method => method === 'PUT' && s.puts.length === 2 ? new TransferError(403) : null;
  const done = t.add('grpA', file());
  await done.run;
  s.intercept = null;
  Object.assign(s.sessions.get(done.id), {state: 'completed', url: '/v0/file/s/done'});
  s.puts.length = 0;
  await t.resume(done);
  expect(s.puts).toEqual([]);
  expect(s.sent[2].url).toBe('/v0/file/s/done');
});

test('several files share the slots, a slow connection sends one chunk at a time', async () => {
  const s = lab(), t = s.open();
  const all = ['grpA', 'grpB', 'grpC'].map(topic => t.add(topic, file()));
  await Promise.all(all.map(e => e.run));
  expect(s.sent.map(m => m.topic).sort()).toEqual(['grpA', 'grpB', 'grpC']);
  expect(s.peak).toBeLessThanOrEqual(3);
  expect(t.slots.active).toBe(0);

  let slow = 3, peak = 0, puts = 0;
  s.intercept = method => {
    if (method !== 'PUT') return null;
    if (slow > 0) return slow-- && new TransferError(408);
    peak = Math.max(peak, t.slots.active);
    puts++;
    return null;
  };
  const entry = t.add('grpA', file());
  await entry.run;
  expect([peak, puts, s.sent.length, t.slots.active]).toEqual([1, 6, 4, 0]);
}, 20000);

test('waiting for a slot ends upon cancel', async () => {
  const s = lab(), t = s.open();
  const all = ['grpA', 'grpB'].map(topic => t.add(topic, file()));
  while (!s.puts.length) await settle();
  t.cancel(all[0]);
  await all[1].run;
  expect(s.sent.map(m => m.topic)).toEqual(['grpB']);
  expect(t.slots).toMatchObject({active: 0, waiting: []});
});

test('uploads with bounded parallelism, then sends one message', async () => {
  const s = lab(), t = s.open();
  const entry = t.add('grpA', file(), {seq: 3, content: {txt: 'q'}});
  await entry.run;
  expect(s.sent).toEqual([{cmid: entry.cmid, url: '/v0/file/s/s0', topic: 'grpA', reply: {seq: 3, content: {txt: 'q'}}}]);
  expect(s.sessions.get('s0').bytes.equals(bytes)).toBe(true);
  expect(s.puts.sort()).toEqual([0, 1, 2, 3, 4, 5]);
  expect(s.peak).toBe(3);
  expect(t.entries).toEqual([]);
  expect(sessionStorage.tab.size).toBe(0);
});

test('after a reload the same file continues with the missing chunks only', async () => {
  const s = lab(), t = s.open();
  let done = 0;
  s.intercept = method => method === 'PUT' && done++ >= 2 ? new TransferError(0) : null;
  const entry = t.add('grpA', file());
  while (s.puts.length < 2) await settle();
  t.pause(entry);
  const before = s.puts.slice();
  s.intercept = null;

  const next = s.open();
  const [restored] = next.entries;
  expect(restored).toMatchObject({state: 'select', name: '方案.zip', cmid: entry.cmid});
  next.restore();
  expect(restored.state).toBe('select');
  // Another size, then the same size but another content.
  await next.select(restored, file(randomBytes(100)));
  expect(restored).toMatchObject({state: 'select', error: 'different'});
  await next.select(restored, file(randomBytes(bytes.length)));
  expect(restored).toMatchObject({state: 'select', error: 'different', cmid: entry.cmid});
  expect(s.puts).toEqual(before);
  await next.select(restored, file());
  expect(s.sent.map(m => m.cmid)).toEqual([entry.cmid]);
  expect(s.puts.slice().sort()).toEqual([0, 1, 2, 3, 4, 5]);
  expect(s.sessions.size).toBe(1);
});

test('pause stops requests, continue sends the rest', async () => {
  const s = lab(), t = s.open();
  const entry = t.add('grpA', file());
  while (!s.puts.length) await settle();
  t.pause(entry);
  // Requests sent before the pause may still reach the server.
  while (s.active) await settle();
  const count = s.puts.length;
  await settle();
  expect(s.puts.length).toBe(count);
  expect(entry.state).toBe('paused');
  await t.resume(entry);
  expect(s.sent).toHaveLength(1);
  expect(new Set(s.puts).size).toBe(6);
});

test('reload between completion and the message: the message is sent without the file, same ID', async () => {
  const s = lab();
  const t = s.open({send: () => new Promise(() => {})});
  const entry = t.add('grpA', file());
  while (!entry.url) await settle();
  const next = s.open();
  next.restore();
  await next.entries[0]?.run;
  expect(s.sent).toEqual([expect.objectContaining({cmid: entry.cmid, url: entry.url})]);
  expect(s.completes).toBe(1);
});

test('network errors are retried a limited number of times and continue after a reconnect', async () => {
  jest.useFakeTimers({doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask']});
  const s = lab(), t = s.open();
  s.intercept = method => method === 'PUT' ? new TransferError(0) : null;
  const entry = t.add('grpA', file());
  for (let i = 0; i < 1500 && entry.state !== 'failed'; i++) await jest.advanceTimersByTimeAsync(100);
  expect(entry).toMatchObject({state: 'failed', error: 'network'});
  s.intercept = null;
  t.restore();
  for (let i = 0; i < 100 && !s.sent.length; i++) await jest.advanceTimersByTimeAsync(100);
  expect(s.sent).toHaveLength(1);
  jest.useRealTimers();
});

test('an expired session starts again, a denied one is reported', async () => {
  const s = lab(), t = s.open();
  const entry = t.add('grpA', file());
  while (!s.puts.length) await settle();
  t.pause(entry);
  s.sessions.clear();
  await t.resume(entry);
  expect(s.sent).toHaveLength(1);

  s.intercept = (method, path) => path.endsWith('complete') ? new TransferError(403) : null;
  const denied = t.add('grpA', file());
  await denied.run;
  expect(denied).toMatchObject({state: 'failed', error: 'denied'});
  t.cancel(denied);
  await settle();
  expect(t.entries).toEqual([]);
  expect(s.sent).toHaveLength(1);
});

test('chunks lost by the server are sent again', async () => {
  const s = lab(), t = s.open();
  s.intercept = (method, path) => {
    if (path.endsWith('complete') && !s.completes++) {
      s.sessions.get('s0').parts.delete(2);
      return new TransferError(409, {missing: [2]});
    }
  };
  await t.add('grpA', file()).run;
  expect(s.puts.filter(n => n === 2)).toHaveLength(2);
  expect(s.puts).toHaveLength(7);
  expect(s.sent).toHaveLength(1);
});

test('unsupported server falls back, logout and a lost chat leave nothing behind', async () => {
  const s = lab(), t = s.open();
  s.intercept = method => method === 'POST' ? new TransferError(501) : null;
  const refused = t.add('grpC', file());
  await refused.run;
  expect(refused).toMatchObject({state: 'failed', error: 'server'});
  t.cancel(refused);
  s.intercept = null;
  t.add('grpA', file());
  t.add('grpB', file());
  while (!s.puts.length) await settle();
  t.forget('grpA');
  expect(t.entries.map(e => e.topic)).toEqual(['grpB']);
  t.close();
  await settle();
  await settle();
  expect(s.sent).toEqual([]);
  expect(sessionStorage.tab.size).toBe(0);
  expect(s.open().entries).toEqual([]);
});

test('reload before the checksum is known: only the file with the same name and time is accepted', async () => {
  const s = lab(), bytes = randomBytes(5 * MB + 100);
  const file = (name, data, lastModified = 1000) => new File([data], name, {lastModified});
  const options = {server: 'http://local', uid: 'usrMe', client: {}, changed: () => {}, http: s.http, send: async e => { s.sent.push(e); }};
  const before = new Transfers(options);
  before.pause(before.add('grpTest', file('A.zip', bytes)));
  const after = new Transfers(options), entry = after.entries[0];
  expect(entry.sha256).toBeUndefined();
  for (const other of [file('B.zip', randomBytes(bytes.length)), file('A.zip', randomBytes(bytes.length), 2000)]) {
    await after.select(entry, other);
    expect(entry).toMatchObject({state: 'select', error: 'different'});
  }
  expect(s.sent).toEqual([]);
  await after.select(entry, file('A.zip', bytes));
  expect(s.sent).toHaveLength(1);
});

test('a first-contact upload records an unbound start and binds only to the first chat', async () => {
  const client = {cacheGetTopic: () => ({})};
  const t = lab().open({client});
  const entry = t.add('usrPeer', file(bytes.slice(0, 8)));
  try {
    expect(entry.instance).toBe('');
    expect(JSON.parse(sessionStorage.getItem(t.storageKey))[0].instance).toBe('');
    client.onChatBound({name: 'usrPeer', instance: 'one'});
    client.onChatBound({name: 'usrPeer', instance: 'two'});
    expect(entry.instance).toBe('one');
    expect(JSON.parse(sessionStorage.getItem(t.storageKey))[0].instance).toBe('one');
  } finally {
    await entry.run;
  }
});

test('a legacy upload without a binding never adopts a new contact automatically', () => {
  const client = {};
  const s = lab();
  sessionStorage.setItem(s.open().storageKey, JSON.stringify([{topic: 'usrPeer', key: 'legacy'}]));
  const t = s.open({client});
  client.onChatBound({name: 'usrPeer', instance: 'new'});
  expect(t.entries[0].instance).toBeUndefined();
});
