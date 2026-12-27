import { clientId } from './outbox.js';
import { hashFile } from './sha256.js';

// Files larger than this are uploaded in chunks which survive a lost
// connection and a page reload.
export const CHUNKED_MIN_SIZE = 4 << 20;
// Chunks sent at once by all files together: the server limits an account.
const PARALLEL = 3;
const ATTEMPTS = 6;
// How long to wait for a busy server.
const BUSY_LIMIT = 5 * 60000;
// Used for hashing only until the server tells its own.
const CHUNK_SIZE = 4 << 20;

// Uploads the user has to do something about, for the marks in the list of chats.
export function failedUploads(failures, transfers) {
  return failures.concat(transfers.filter(entry => entry.state === 'failed' || entry.state === 'select'));
}

export class TransferError extends Error {
  constructor(code, params) {
    super('Upload: ' + code);
    this.code = code;
    this.params = params;
  }
}

function request(base, auth) {
  return (method, path, {body, headers, signal, onProgress} = {}) => new Promise((resolve, reject) => {
    signal?.throwIfAborted();
    const credentials = auth();
    // Logged out by the server: continue after the next login.
    if (!credentials) return reject(new TransferError(401));
    const xhr = new XMLHttpRequest();
    const abort = () => xhr.abort();
    const finish = (settle, value) => {
      signal?.removeEventListener('abort', abort);
      settle(value);
    };
    xhr.open(method, base + '/v0/file/chunked/' + path);
    for (const [name, value] of Object.entries({...credentials, ...headers})) xhr.setRequestHeader(name, value);
    xhr.upload.onprogress = e => onProgress?.(e.loaded);
    xhr.onload = () => {
      let ctrl;
      try {
        ctrl = JSON.parse(xhr.responseText).ctrl;
      } catch {
        // A proxy answers with a page of its own.
      }
      if (xhr.status >= 200 && xhr.status < 300 && ctrl) finish(resolve, ctrl.params || {});
      else finish(reject, new TransferError(xhr.status >= 200 && xhr.status < 300 ? 502 : xhr.status, ctrl?.params));
    };
    // The server waits for slow chunks up to 94 seconds.
    xhr.timeout = 150000;
    xhr.ontimeout = () => finish(reject, new TransferError(408));
    xhr.onerror = () => finish(reject, new TransferError(0));
    xhr.onabort = () => finish(reject, signal?.reason || new TransferError(0));
    signal?.addEventListener('abort', abort);
    xhr.send(body);
  });
}

const SAVED = ['instance', 'key', 'cmid', 'topic', 'name', 'size', 'mime', 'reply', 'modified', 'sha256', 'id', 'url', 'created'];

// States of an upload on the server which can be continued.
const OPEN_STATES = ['uploading', 'merging', 'completed'];

// One instance per account. Records live as long as the tab: after a reload the
// browser does not give the file back, the user has to select it again.
export default class Transfers {
  // changed: an upload was added, removed or changed its state. The frequent
  // progress reports go to onProgress, so that they don't redraw the whole page.
  constructor({client, server, uid, changed, send, http}) {
    this.client = client;
    if (client) client.onChatBound = topic => {
      // Empty string is an upload started before the first contact. Older
      // records omitted this field entirely and require explicit confirmation.
      let changed = false;
      for (const entry of this.entries) {
        if (entry.topic === topic.name && entry.instance === '') {
          entry.instance = topic.instance;
          changed = true;
        }
      }
      if (changed) this.save();
    };
    this.storageKey = JSON.stringify(['tinode-transfers', server, uid]);
    this.changed = changed;
    this.send = send;
    this.http = http || request(server, () => {
      const token = client.getAuthToken()?.token;
      return token && {'X-Tinode-APIKey': client._apiKey, 'X-Tinode-Auth': 'Token ' + token};
    });
    this.slots = {limit: PARALLEL, active: 0, waiting: []};
    this.entries = [];
    try {
      this.entries = JSON.parse(sessionStorage.getItem(this.storageKey) || '[]')
        .map(saved => ({...saved, state: saved.url ? 'finishing' : 'select', progress: 0}));
    } catch {
      // Storage may be disabled.
    }
  }

  // Nobody is logged in: the next user of this tab must not find anything.
  static clear() {
    try {
      Object.keys(sessionStorage).filter(key => key.startsWith('["tinode-')).forEach(key => sessionStorage.removeItem(key));
    } catch {
      // Storage may be disabled.
    }
  }

  save() {
    if (this.closed) return;
    try {
      const rows = this.entries.map(e => Object.fromEntries(SAVED.map(name => [name, e[name]])));
      if (rows.length) sessionStorage.setItem(this.storageKey, JSON.stringify(rows));
      else sessionStorage.removeItem(this.storageKey);
    } catch {
      // The upload continues but would not survive a reload.
    }
  }

  set(entry, change) {
    if (this.closed || !this.entries.includes(entry)) return;
    const same = ['state', 'error'].every(name => !(name in change) || change[name] === entry[name]);
    Object.assign(entry, change);
    if (same) this.onProgress?.();
    else this.changed(this.entries.slice());
  }

  add(topic, file, reply) {
    const entry = {key: clientId(), cmid: clientId(), topic, name: file.name,
      instance: this.client?.cacheGetTopic?.(topic)?.instance || '', size: file.size,
      mime: file.type || 'application/octet-stream', reply: reply || null, created: Date.now(),
      modified: file.lastModified, file, state: 'hashing', progress: 0};
    this.entries.push(entry);
    this.save();
    this.start(entry);
    return entry;
  }

  // After login: messages for files which have been uploaded completely.
  restore() {
    for (const entry of this.entries) {
      if (entry.url || (entry.state === 'failed' && entry.error === 'network')) this.start(entry);
    }
    this.changed(this.entries.slice());
  }

  start(entry) {
    if (entry.run || this.closed) return entry.run;
    const abort = entry.abort = new AbortController();
    this.set(entry, {error: null, state: entry.url ? 'finishing' : entry.hashes ? 'uploading' : 'hashing'});
    const run = this.work(entry, abort.signal).catch(err => {
      if (!abort.signal.aborted) this.fail(entry, err);
    }).finally(() => {
      if (entry.run === run) entry.run = null;
    });
    entry.run = run;
    return run;
  }

  fail(entry, err) {
    const reasons = {0: 'network', 401: 'network', 403: 'denied', 404: 'expired', 410: 'expired', 408: 'network', 409: 'conflict', 413: 'large',
      422: 'corrupt', 429: 'busy', 502: 'network', 503: 'network', 504: 'network'};
    const error = err instanceof TransferError ? reasons[err.code] || 'server' : err.sending ? 'send' : 'file';
    if (error === 'expired' || error === 'corrupt' || error === 'conflict') {
      // The next attempt starts a new session.
      Object.assign(entry, {id: null, key: clientId()});
    }
    if (error === 'file') {
      Object.assign(entry, {file: null, hashes: null});
    }
    this.set(entry, {state: error === 'file' ? 'select' : 'failed', error});
    this.save();
  }

  pause(entry) {
    if (entry.state !== 'uploading' && entry.state !== 'hashing') return;
    entry.abort.abort();
    entry.run = null;
    this.set(entry, {state: 'paused'});
  }

  resume(entry) {
    if (!entry.url && !entry.file) return this.set(entry, {state: 'select'});
    return this.start(entry);
  }

  // The user has selected a file again. It must be the same one.
  async select(entry, file) {
    if (entry.run) return entry.run;
    // Reloaded before the checksum was known: the contents can't be compared.
    const other = !entry.sha256 && (file.name !== entry.name || file.lastModified !== entry.modified);
    if (other || file.size !== entry.size) return this.set(entry, {error: 'different'});
    const before = {file: entry.file, hashes: entry.hashes};
    Object.assign(entry, {file, hashes: null, expected: entry.sha256});
    await this.start(entry);
    if (entry.error === 'different') Object.assign(entry, before);
  }

  cancel(entry) {
    entry.abort?.abort();
    const {id} = entry;
    this.entries = this.entries.filter(e => e !== entry);
    this.save();
    this.changed(this.entries.slice());
    // Best effort: abandoned sessions expire.
    if (id && !entry.url) this.http('DELETE', id).catch(() => {});
  }

  forget(topic) {
    this.entries.filter(e => e.topic === topic).forEach(e => this.cancel(e));
  }

  close() {
    if (this.client) this.client.onChatBound = undefined;
    this.entries.forEach(e => e.abort?.abort());
    this.entries = [];
    this.save();
    this.closed = true;
  }

  // Takes a turn to send a chunk.
  async turn(signal, operation) {
    const {slots} = this;
    if (slots.active >= slots.limit) {
      await new Promise((resolve, reject) => {
        slots.waiting.push(resolve);
        signal.addEventListener('abort', () => {
          const i = slots.waiting.indexOf(resolve);
          if (i >= 0) {
            slots.waiting.splice(i, 1);
            reject(signal.reason);
          }
        }, {once: true});
      });
    } else {
      slots.active++;
    }
    try {
      signal.throwIfAborted();
      return await operation();
    } catch (err) {
      // Too slow to send several chunks at once: each gets the whole bandwidth.
      if (err.code === 408) slots.limit = 1;
      throw err;
    } finally {
      // The turn passes to the next one.
      if (slots.active <= slots.limit && slots.waiting.length) slots.waiting.shift()();
      else slots.active--;
    }
  }

  async retry(signal, operation) {
    const since = Date.now();
    for (let n = 1; ; n++) {
      try {
        return await operation();
      } catch (err) {
        signal.throwIfAborted();
        const again = err instanceof TransferError && (err.code === 0 || err.code === 408 || err.code === 429 || err.code >= 500 && err.code !== 501);
        if (again && err.params?.what === 'busy' && Date.now() - since < BUSY_LIMIT) n = Math.min(n, 2);
        if (!again || n >= ATTEMPTS) throw err;
        const wait = Math.max(+err.params?.retry_after || 0, Math.min(15000, 500 * 2 ** n)) * (0.75 + Math.random() / 2);
        await new Promise((resolve, reject) => {
          const timer = setTimeout(resolve, Math.min(wait, 60000));
          signal.addEventListener('abort', () => { clearTimeout(timer); reject(signal.reason); }, {once: true});
        });
      }
    }
  }

  async hash(entry, size, signal) {
    this.set(entry, {state: 'hashing', progress: 0});
    entry.hashes = await hashFile(entry.file, size, {signal, onProgress: progress => this.set(entry, {progress})});
    entry.hashes.size = size;
  }

  async work(entry, signal) {
    if (!entry.url) {
      if (!entry.hashes) await this.hash(entry, CHUNK_SIZE, signal);
      if (entry.expected && entry.expected !== entry.hashes.whole) {
        this.set(entry, {state: 'select', error: 'different', file: null});
        return;
      }
      entry.sha256 = entry.hashes.whole;
      this.save();
      const session = await this.open(entry, signal);
      if (session.chunk_size !== entry.hashes.size) await this.hash(entry, session.chunk_size, signal);
      entry.url = await this.upload(entry, session, signal);
      this.save();
    }
    this.set(entry, {state: 'finishing', progress: 1});
    try {
      await this.send(entry);
    } catch (err) {
      throw Object.assign(err, {sending: true});
    }
    if (signal.aborted) return;
    this.entries = this.entries.filter(e => e !== entry);
    this.save();
    this.changed(this.entries.slice());
  }

  async open(entry, signal) {
    let session;
    if (entry.id) {
      session = await this.retry(signal, () => this.http('GET', entry.id, {signal})).catch(err => {
        if (err.code !== 404) throw err;
      });
      if (!OPEN_STATES.includes(session?.state)) {
        // Expired or canceled: start over.
        session = null;
        entry.key = clientId();
      }
    }
    const create = () => this.retry(signal, () => this.http('POST', '', {signal, headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({topic: entry.topic, name: entry.name, size: entry.size, mime: entry.mime,
        sha256: entry.sha256, key: entry.key})}));
    session ||= await create();
    if (!OPEN_STATES.includes(session.state)) {
      // The key belongs to a session which is over.
      entry.key = clientId();
      session = await create();
    }
    entry.id = session.id;
    this.save();
    return session;
  }

  async upload(entry, session, signal) {
    // The reply to the previous completion was lost.
    if (session.url) return session.url;
    const {size, file, hashes} = entry, chunk = session.chunk_size;
    const length = n => Math.min(size, (n + 1) * chunk) - n * chunk;
    const total = Math.ceil(size / chunk);
    let missing = Array.from({length: total}, (_, n) => n);
    let received = session.received || [];
    // The list is checked by the server once more upon completion.
    for (let round = 0; ; round++) {
      const done = new Map(received.map(n => [n, length(n)]));
      const show = () => this.set(entry, {state: 'uploading',
        progress: [...done.values()].reduce((sum, v) => sum + v, 0) / size});
      const queue = missing.filter(n => !done.has(n));
      // The first failure stops the others.
      const group = new AbortController();
      const both = AbortSignal.any([signal, group.signal]);
      show();
      const worker = async () => {
        for (let n = queue.shift(); n !== undefined; n = queue.shift()) {
          let corrupted = 0;
          await this.retry(both, async function attempt() {
            try {
              await this.turn(both, () => this.http('PUT', entry.id + '/' + n, {signal: both, body: file.slice(n * chunk, n * chunk + length(n)),
                headers: {'Content-Type': 'application/octet-stream', 'X-Chunk-SHA256': hashes.chunks[n]},
                onProgress: bytes => { done.set(n, Math.min(bytes, length(n))); show(); }}));
            } catch (err) {
              done.delete(n);
              // Damaged on the way.
              if (err.code === 422 && ++corrupted < 3) return attempt.call(this);
              throw err;
            }
          }.bind(this));
          done.set(n, length(n));
          show();
        }
      };
      try {
        await Promise.all(Array.from({length: PARALLEL}, worker));
      } catch (err) {
        group.abort(err);
        throw err;
      }
      this.set(entry, {state: 'finishing', progress: 1});
      try {
        return (await this.retry(signal, () => this.http('POST', entry.id + '/complete', {signal}))).url;
      } catch (err) {
        if (err.code !== 409 || !err.params?.missing?.length || round >= 2) throw err;
        missing = err.params.missing;
        received = Array.from({length: total}, (_, n) => n).filter(n => !missing.includes(n));
      }
    }
  }
}
