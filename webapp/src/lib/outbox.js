import { CommError } from 'tinode-sdk';

// The JSON snapshot is separate from both the editable input and the SDK's mutable display object.
export const CMID = 'x-im-cmid';
export function clientId(random = crypto) {
  return random.randomUUID?.() || Array.from(random.getRandomValues(new Uint8Array(16)),
    byte => byte.toString(16).padStart(2, '0')).join('');
}

export const definiteFailure = CommError.isDefiniteFailure;

// Resolve only after commit, including the initial insert. Read-modify-write in one
// transaction serializes claims from concurrent tabs, even without Web Locks.
function transaction(mode, operation) {
  return new Promise((resolve, reject) => {
    const open = indexedDB.open('tinode-web-outbox', 1);
    open.onupgradeneeded = () => {
      open.result.createObjectStore('pending', {keyPath: ['server', 'uid', 'topic', 'id']})
        .createIndex('account', ['server', 'uid']);
    };
    open.onerror = () => reject(open.error);
    open.onsuccess = () => {
      const db = open.result;
      try {
        const tx = db.transaction('pending', mode);
        const result = operation(tx.objectStore('pending'));
        tx.oncomplete = () => resolve(result?.result);
        tx.onabort = () => reject(tx.error);
      } catch (err) {
        reject(err);
      } finally {
        db.close();
      }
    };
  });
}

const key = row => [row.server, row.uid, row.topic, row.id];
function update(row, change) {
  return transaction('readwrite', store => {
    const request = store.get(key(row));
    request.onsuccess = () => {
      if (request.result && change(request.result)) {
        store.put(request.result);
      }
    };
    return request;
  });
}

export default class Outbox {
  constructor(client, server, report, {timeout = 8000, retries = 3, selectedTopic = () => null} = {}) {
    this.client = client;
    this.server = server;
    this.uid = client.getCurrentUserID();
    this.report = report;
    this.timeout = timeout;
    this.retries = retries;
    this.entries = new Map();
    this.selectedTopic = selectedTopic;
    this.recoveries = new Map();
  }

  active() {
    return !this.closed && this.uid && this.client.isMe(this.uid);
  }

  close() {
    this.closed = true;
    this.cancelRecovery();
    this.entries.forEach(entry => clearTimeout(entry.timer));
    this.entries.clear();
  }

  async enqueue(topic, pub, id = clientId()) {
    if (!this.active()) {
      throw new Error('Session ended');
    }
    const payload = JSON.stringify({content: pub.content, head: {...pub.head, [CMID]: id}});
    const row = {server: this.server, uid: this.uid, topic: topic.name, id, payload,
      created: Date.now(), attempts: 0};
    await transaction('readwrite', store => store.add(row));
    this.track(row, true);
  }

  async restore(reconnected = false) {
    const rows = await transaction('readonly', store => store.index('account').getAll([this.server, this.uid]));
    rows.sort((a, b) => a.created - b.created).forEach(row => this.track(row));
    if (reconnected && this.active()) {
      const names = new Set(rows.filter(row => !row.failed).map(row => row.topic));
      await Promise.all([...names].map(name => this.client.getTopic(name).isSubscribed() ?
        this.resume(name) : this.onTerm(name)));
    }
  }

  cancelRecovery() {
    this.recoveries.forEach(task => clearTimeout(task.timer));
    this.recoveries.clear();
  }

  // Only a real reconnect or successful rejoin renews an exhausted budget.
  // Ordinary restore (including a page reload) must not defeat the retry cap.
  async resume(name) {
    await Promise.all([...this.entries.values()].filter(e => e.row.topic === name).map(async entry => {
      await entry.flight;
      if (!this.active() || entry.removed || entry.row.failed || !this.client.isAuthenticated()) {
        return;
      }
      if (entry.row.attempts > this.retries) {
        const row = await update(entry.row, current => {
          if (current.failed || current.until > Date.now() || current.attempts <= this.retries) {
            return false;
          }
          current.attempts = 0;
          return true;
        });
        if (!row) {
          return this.remove(entry.row);
        }
        entry.row = row;
      }
      if (!entry.timer && !entry.flight) {
        this.schedule(entry);
      }
    }));
  }

  onTerm(name) {
    const needed = () => this.active() && this.client.isAuthenticated() &&
      (name === 'me' || this.selectedTopic() === name || [...this.entries.values()].some(e =>
        e.row.topic === name && !e.row.failed && !e.removed));
    if (!needed() || this.recoveries.has(name)) {
      return;
    }
    // Freeze the history cursor now. A late echo during backoff must
    // not move the lower bound past messages missed during failover.
    const topic = this.client.getTopic(name);
    const since = topic.maxMsgSeq() + 1;
    const task = {};
    this.recoveries.set(name, task);
    this.entries.forEach(entry => {
      if (entry.row.topic === name) {
        clearTimeout(entry.timer);
        entry.timer = null;
      }
    });
    const retry = attempt => {
      const wait = Math.min(4000, 250 * 2 ** attempt) * (0.75 + Math.random() / 2);
      task.timer = setTimeout(() => {
        task.flight = rejoin(attempt);
      }, wait);
    };
    const rejoin = async attempt => {
      if (this.recoveries.get(name) !== task) {
        return;
      }
      if (!needed()) {
        this.recoveries.delete(name);
        return;
      }
      try {
        const query = topic.startMetaQuery().withLaterSub();
        if (name === 'me') {
          query.withDesc().withTags().withCred();
        } else {
          query.withLaterDesc().withAux().withData(since, undefined, 100).withLaterDel();
        }
        await topic.subscribe(query.build());
        if (!topic.isSubscribed()) {
          throw new Error('Subscription not established');
        }
      } catch (err) {
        if (this.recoveries.get(name) === task) {
          if (attempt < 6 && needed() && !definiteFailure(err)) {
            retry(attempt + 1);
          } else {
            this.recoveries.delete(name);
          }
        }
        return;
      }
      if (this.recoveries.get(name) === task) {
        this.recoveries.delete(name);
        await this.resume(name).catch(this.report);
      }
    };
    retry(0);
  }

  track(row, initial = false) {
    if (!this.active()) {
      return;
    }
    const topic = this.client.getTopic(row.topic);
    if (topic.isClientMessageConfirmed(row.id)) {
      this.remove(row);
      return;
    }
    const k = JSON.stringify(key(row));
    let entry = this.entries.get(k);
    if (!entry) {
      const draft = topic.queueDraft({...JSON.parse(row.payload), topic: row.topic, ts: new Date(row.created),
        _fatal: row.failed, _failed: !initial, _reupload: row.reupload});
      entry = {topic, draft, row};
      this.entries.set(k, entry);
      draft._retry = () => this.run(entry, true);
      draft._discard = () => this.remove(row);
      draft._confirmed = () => this.remove(row);
      topic.onData?.();
    }
    if (!entry.flight && !entry.timer && !row.failed && row.attempts <= this.retries) {
      if (initial) {
        this.run(entry);
      } else {
        this.schedule(entry);
      }
    }
  }

  confirm(data) {
    const id = data.head?.[CMID];
    if (id && data.from === this.uid && this.client.getTopic(data.topic).isClientMessageConfirmed(id)) {
      const entry = this.entries.get(JSON.stringify([this.server, this.uid, data.topic, id]));
      if (entry) {
        this.remove(entry.row);
      }
    }
  }

  remove(row) {
    const k = JSON.stringify(key(row));
    const entry = this.entries.get(k);
    if (entry?.removed) {
      return entry.removed;
    }
    const removal = transaction('readwrite', store => store.delete(key(row))).then(() => {
      this.entries.delete(k);
      entry?.topic.discardClientDraft(row.id);
    }).catch(err => {
      if (entry) {
        entry.removed = null;
      }
      this.report(err);
    });
    if (entry) {
      clearTimeout(entry.timer);
      entry.removed = removal;
    }
    return removal;
  }

  schedule(entry) {
    const {row} = entry;
    if (!this.active() || entry.removed || row.failed || this.recoveries.has(row.topic) || row.attempts > this.retries ||
        !this.client.isAuthenticated()) {
      return;
    }
    const delay = 1000 * 2 ** Math.max(0, row.attempts - 1) * (0.75 + Math.random() / 2);
    entry.timer = setTimeout(() => {
      entry.timer = null;
      this.run(entry);
    }, globalThis.navigator?.locks ? delay : Math.max(delay, (row.until || 0) - Date.now()));
  }

  run(entry, manual = false) {
    if (entry.flight || entry.removed || !this.active()) {
      return entry.flight;
    }
    clearTimeout(entry.timer);
    entry.timer = null;
    // A Web Lock also covers suspended tabs. In insecure contexts use the IDB
    // claim alone, with a bounded expiry so a crashed page cannot strand a draft.
    const locks = globalThis.navigator?.locks;
    const flight = locks ? locks.request('outbox:' + JSON.stringify(key(entry.row)), {ifAvailable: true},
      lock => lock ? this.attempt(entry, manual, true) : this.schedule(entry)) : this.attempt(entry, manual);
    entry.flight = flight.catch(err => {
      entry.draft._failed = true;
      entry.topic.onData?.();
      this.report(err);
    }).finally(() => {
      entry.flight = null;
    });
    return entry.flight;
  }

  async attempt(entry, manual, locked = false) {
    if (!this.active() || entry.removed) {
      return;
    }
    const {topic, draft} = entry;
    if (topic.isClientMessageConfirmed(entry.row.id)) {
      return this.remove(entry.row);
    }
    if (!this.client.isAuthenticated()) {
      draft._failed = true;
      topic.onData?.();
      return;
    }
    let claimed = false;
    const row = await update(entry.row, current => {
      if ((!locked && current.until > Date.now()) || (!manual && (current.failed || current.attempts > this.retries))) {
        return false;
      }
      current.attempts++;
      current.failed = false;
      // Allow time for the SDK subscribe timeout as well as the publish timeout.
      current.until = Date.now() + this.timeout + (topic.isSubscribed() ? 1000 : 7000);
      claimed = true;
      return true;
    });
    if (!row) {
      return this.remove(entry.row);
    }
    entry.row = row;
    if (!claimed) {
      draft._fatal = row.failed;
      draft._reupload = row.reupload;
      draft._failed = true;
      topic.onData?.();
      return this.schedule(entry);
    }
    draft._failed = draft._fatal = draft._reupload = false;
    topic.onData?.();
    try {
      if (!this.active() || entry.removed) {
        throw new Error('Session ended');
      }
      if (!topic.isSubscribed()) {
        await topic.subscribe(topic.startMetaQuery().withLaterDesc().withLaterSub().withLaterData(24).build());
      }
      if (!this.active() || entry.removed || !this.client.isAuthenticated() || Date.now() >= row.until - this.timeout) {
        throw new Error('Session or claim expired');
      }
      if (!topic.isClientMessageConfirmed(row.id)) {
        // Never serialize the bubble, which can contain upload progress or UI mutations.
        await topic.publishMessage({...JSON.parse(row.payload), topic: row.topic, from: row.uid,
          ts: draft.ts, noecho: false}, this.timeout);
      }
      if (!topic.isClientMessageConfirmed(row.id)) {
        throw new Error('Missing confirmation');
      }
      if (topic.isArchived()) {
        topic.archive(false).catch(() => {});
      }
      return this.remove(row);
    } catch (err) {
      if (entry.removed) {
        return entry.removed;
      }
      if (topic.isClientMessageConfirmed(row.id)) {
        return this.remove(row);
      }
      draft._failed = true;
      draft._fatal = definiteFailure(err);
      draft._reupload = err.code === 422 && err.params?.what === 'attachment';
      topic.onData?.();
      await update(row, current => {
        if (current.attempts !== row.attempts) {
          return false;
        }
        current.failed = row.failed = draft._fatal;
        current.reupload = row.reupload = draft._reupload;
        current.until = row.until = 0;
        return true;
      });
      this.schedule(entry);
    }
  }
}
