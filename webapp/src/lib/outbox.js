import { CommError, Drafty } from 'tinode-sdk';

// The JSON snapshot is separate from both the editable input and the SDK's mutable display object.
export const CMID = 'x-im-cmid';
export function clientId(random = crypto) {
  return random.randomUUID?.() || Array.from(random.getRandomValues(new Uint8Array(16)),
    byte => byte.toString(16).padStart(2, '0')).join('');
}

export const definiteFailure = CommError.isDefiniteFailure;

// The server has refused to take the message for now. This attempt saved nothing.
export const throttleReason = err => err.transport ? null : err.code === 429 ? 'rate' :
  err.code === 503 && ['overload', 'rate_unavailable'].includes(err.params?.what) ? err.params.what : null;
// Give up waiting for a turn after this long and let the user decide.
const THROTTLE_LIMIT = 120000;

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

// Sequence numbers are local to one chat lifetime. Keep quoted text and
// forwards from other topics, but never apply an old edit to a reused number.
function rebindPayload(row) {
  const {head, content} = JSON.parse(row.payload);
  delete head.replace;
  delete head.reply;
  if (head.forwarded?.startsWith(row.topic + ':')) delete head.forwarded;
  for (const entity of content?.ent || []) {
    const data = entity.data;
    if (entity.tp === 'EX' && Drafty.isFormResponseType(data?.mime) && data.val?.resp) {
      delete data.val.seq;
    }
  }
  return JSON.stringify({content, head});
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
    this.revoked = new Set();
    // Messages refused because of the rate or overload. They are sent one by
    // one in the original order; newer messages wait behind them.
    this.throttled = new Set();
    this.throttledUntil = 0;
    // One of them is being sent.
    this.pacing = false;
    this.lastCreated = 0;
    this.firstContacts = new Map();
  }

  active() {
    return !this.closed && this.uid && this.client.isMe(this.uid);
  }

  close() {
    this.closed = true;
    this.sync?.close();
    this.cancelRecovery();
    this.entries.forEach(entry => clearTimeout(entry.timer));
    this.entries.clear();
    clearTimeout(this.paceTimer);
    clearTimeout(this.expireTimer);
    this.throttled.clear();
  }

  async enqueue(topic, pub, id = clientId(), instance = topic.instance) {
    if (!this.active() || this.revoked.has(topic.name)) {
      throw new Error('Session ended');
    }
    const payload = JSON.stringify({content: pub.content, head: {...pub.head, [CMID]: id}});
    // Unique: messages are sent in this order.
    const created = this.lastCreated = Math.max(Date.now(), this.lastCreated + 1);
    const row = {server: this.server, uid: this.uid, topic: topic.name, id, payload, created, attempts: 0};
    if (topic.isP2PType()) {
      row.instance = instance;
      row.published = instance === null;
      if (!instance && !row.published) {
        if (!this.firstContacts.has(row.topic)) this.firstContacts.set(row.topic, id);
        row.batch = this.firstContacts.get(row.topic);
      }
    }
    await transaction('readwrite', store => store.add(row));
    this.track(row, true);
  }

  async restore(reconnected = false) {
    const rows = await transaction('readonly', store => store.index('account').getAll([this.server, this.uid]));
    rows.sort((a, b) => a.created - b.created).forEach(row => this.track(row));
    if (reconnected && this.active()) {
      const names = new Set(rows.filter(row => !row.failed || this.entries.get(JSON.stringify(key(row)))?.manual)
        .map(row => row.topic));
      await Promise.all([...names].map(name => this.client.getTopic(name).isSubscribed() ?
        this.resume(name) : this.onTerm(name)));
    }
  }

  // Messages of one chat are sent one at a time in the order they were written.
  // The others wait until this one is confirmed or left to the user.
  waiting(name) {
    return [...this.entries.values()].filter(e => e.row.topic === name && !e.removed && !e.stuck &&
      (e.manual || e.flight || (!e.row.failed && !e.row.revoked && e.row.attempts <= this.retries)))
      .sort((a, b) => a.row.created - b.row.created);
  }

  // Sends the next message of the chat. later: the connection has just been
  // restored, clients should not all send at once.
  advance(name, later = false) {
    if (!this.active() || this.revoked.has(name)) return;
    const queue = this.waiting(name);
    if (!queue.length) return;
    const topic = queue[0].topic;
    if (!this.client.isAuthenticated() || topic._readDisabled) {
      // Continued by resume().
      queue.filter(e => !e.flight).forEach(e => { e.draft._failed = true; });
      topic.onData?.();
      return;
    }
    if (this.recoveries.has(name)) return;
    if (this.throttled.size || this.pacing) {
      queue.filter(e => !e.flight && !this.throttled.has(e)).forEach(e => this.hold(e, this.reason));
      this.pace();
      return;
    }
    const next = queue[0];
    if (next.flight || next.timer) return;
    if (later) this.schedule(next);
    else this.run(next);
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
      entry.stuck = false;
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
        // Resumed twice at once: the first one has set the time of waiting.
        if (this.throttled.has(entry)) return;
        entry.row = row;
      }
      if ((entry.row.waited || entry.row.throttled) && !entry.flight && !this.throttled.has(entry)) {
        // Refused for too long before. Go on one by one, in order.
        this.hold(entry, entry.row.reason, true);
      }
    }));
    this.advance(name, true);
    this.pace();
  }

  // restart: begin a new period of waiting.
  hold(entry, reason = 'rate', restart = false) {
    entry.draft._throttled = this.reason = reason;
    entry.draft._failed = false;
    this.throttled.add(entry);
    if (restart || !entry.row.throttled) {
      // The time limit counts from now, also for those which only wait behind
      // the others. Keep it, and the order, across a page reload.
      const since = entry.row.throttled = Date.now();
      entry.row.waited = false;
      update(entry.row, row => {
        if (row.failed || (row.throttled && !restart)) return false;
        row.throttled = since;
        row.waited = false;
        row.reason = reason;
        return true;
      }).catch(this.report);
    }
    entry.topic.onData?.();
    this.pace();
    this.expire();
  }

  // Runs on its own: sending may be impossible for the whole time.
  expire() {
    clearTimeout(this.expireTimer);
    if (!this.throttled.size || !this.active()) return;
    const end = Math.min(...[...this.throttled].map(e => e.row.throttled)) + THROTTLE_LIMIT;
    this.expireTimer = setTimeout(() => {
      [...this.throttled].filter(e => Date.now() - e.row.throttled >= THROTTLE_LIMIT)
        .forEach(e => this.giveUp(e));
      this.expire();
    }, Math.max(0, end - Date.now()));
  }

  offerRetry(entry) {
    entry.manual = false;
    this.release(entry);
    entry.draft._failed = true;
    entry.draft._fatal = !!entry.row.failed;
    entry.topic.onData?.();
  }

  // Leave the message to the user, or to the next reconnect.
  giveUp(entry) {
    this.offerRetry(entry);
    const {row} = entry, attempts = row.attempts;
    row.attempts = this.retries + 1;
    row.throttled = 0;
    row.waited = true;
    this.advance(row.topic);
    return update(row, current => {
      // Another tab may be sending it.
      if (current.attempts !== attempts || current.until > Date.now()) return false;
      current.attempts = this.retries + 1;
      current.throttled = 0;
      current.waited = true;
      return true;
    }).catch(this.report);
  }

  release(entry) {
    this.throttled.delete(entry);
    entry.draft._throttled = undefined;
  }

  pace() {
    clearTimeout(this.paceTimer);
    if (this.pacing || !this.throttled.size || !this.active()) return;
    this.paceTimer = setTimeout(async () => {
      // Continued by resume() if the connection or all of the topics are lost.
      if (!this.active() || !this.client.isAuthenticated()) return;
      // An earlier message of the same chat may be waiting for its retry.
      const next = [...this.throttled].filter(e => !e.removed && !this.recoveries.has(e.row.topic) &&
        this.waiting(e.row.topic)[0] === e)
        .sort((a, b) => a.row.created - b.row.created)[0];
      if (!next) return;
      this.pacing = true;
      try {
        await this.run(next);
      } finally {
        this.pacing = false;
        this.pace();
      }
    }, Math.max(0, this.throttledUntil - Date.now()));
  }

  onTerm(name) {
    const needed = () => !this.revoked.has(name) && this.active() && this.client.isAuthenticated() &&
      (name === 'me' || (this.selectedTopic() === name && !this.client.cacheGetTopic(name)?._previewPeer) ||
        [...this.entries.values()].some(e =>
          e.row.topic === name && (!e.row.failed || e.manual) && !e.removed));
    if (!needed() || this.recoveries.has(name)) {
      return;
    }
    const topic = this.client.getTopic(name);
    this.sync?.interrupted(topic);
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
        this.pace();
        return;
      }
      try {
        // Background senders need an attachment only. The selected topic
        // reconciles from its own continuous cursor after reattachment.
        const pending = this.waiting(name)[0];
        if (topic.isP2PType() && !topic.instance) {
          // A first contact is created only in attempt(), after a durable claim.
          this.recoveries.delete(name);
          if (pending) await this.resume(name);
          return;
        }
        await topic.subscribe(name === 'me' ?
          topic.startMetaQuery().withSub().withDesc().withTags().withCred().build() : undefined);
        if (!topic.isSubscribed()) {
          throw new Error('Subscription not established');
        }
      } catch (err) {
        if (this.recoveries.get(name) === task) {
          if (err.params?.what === 'instance') {
            this.recoveries.delete(name);
            this.instanceLost(topic, true);
            this.sync?.unavailable(topic, err);
            return;
          }
          if (attempt < 6 && needed() && !definiteFailure(err)) {
            retry(attempt + 1);
          } else {
            this.recoveries.delete(name);
            if (topic._previewPeer && (err.code === 403 || err.code === 404)) {
              const pending = [...this.entries.values()].filter(e =>
                e.row.topic === name && !e.removed && !e.row.failed && !e.flight);
              await Promise.all(pending.map(e => this.recordFailure(e, err))).catch(this.report);
            } else {
              this.sync?.unavailable(topic, err);
              this.entries.forEach(e => {
                if (e.row.topic !== name || e.removed) return;
                if (this.throttled.has(e)) {
                  this.giveUp(e);
                } else if (!e.flight && !e.timer) {
                  // Nothing is going to send it: offer a manual retry.
                  e.stuck = true;
                  this.offerRetry(e);
                }
              });
            }
            this.pace();
          }
        }
        return;
      }
      if (this.recoveries.get(name) === task) {
        this.recoveries.delete(name);
        this.sync?.rejoined(topic);
        await this.resume(name).catch(this.report);
      }
    };
    retry(0);
  }

  revoke(name) {
    this.revoked.add(name);
    clearTimeout(this.recoveries.get(name)?.timer);
    this.recoveries.delete(name);
    return Promise.all([...this.entries.values()].filter(e => e.row.topic === name)
      .map(entry => this.failRevoked(entry)));
  }

  failRevoked(entry) {
    this.release(entry);
    clearTimeout(entry.timer);
    entry.timer = null;
    entry.manual = false;
    entry.row.revoked = entry.row.failed = entry.draft._failed = entry.draft._fatal = true;
    entry.draft._retry = undefined;
    entry.topic.onData?.();
    return update(entry.row, row => {
      row.revoked = row.failed = true;
      row.until = 0;
      return true;
    }).catch(this.report);
  }

  // Persist the first subscription for the other drafts typed while it was pending.
  async bindBatch(row, instance) {
    if (!row.batch) return;
    const belongs = peer => peer.topic === row.topic && peer.batch === row.batch &&
      !peer.instance && peer.published === false;
    await transaction('readwrite', store => {
      const request = store.index('account').getAll([row.server, row.uid]);
      request.onsuccess = () => request.result.filter(belongs).forEach(peer => store.put({...peer, instance}));
    });
    for (const entry of this.entries.values()) {
      if (belongs(entry.row)) entry.row.instance = instance;
    }
    this.firstContacts.delete(row.topic);
  }

  // An absent contact is still actionable from the global pending-message notice.
  notifyPending() {
    if (this.active()) this.onPending?.([...this.entries.values()].filter(e => e.row.detached && !e.removed));
  }

  instanceLost(topic, force = false) {
    for (const entry of this.entries.values()) {
      const {row} = entry;
      if (row.topic !== topic.name || entry.removed || (row.detached && !(force && entry.manual))) continue;
      // A subscribe reply sets the instance before it marks the topic attached.
      if (force || ((row.instance || row.published !== false) && (!topic.instance || row.instance !== topic.instance))) {
        this.detach(entry);
      }
    }
  }

  detach(entry) {
    const {row, draft, topic} = entry;
    this.release(entry);
    clearTimeout(entry.timer);
    entry.timer = null;
    entry.manual = false;
    row.detached = row.failed = draft._failed = draft._fatal = true;
    draft._retry = () => {
      if (!this.confirmResend || this.confirmResend(entry)) return this.run(entry, true);
    };
    this.notifyPending();
    topic.onData?.();
    this.advance(row.topic);
    return update(row, current => {
      if (current.instance !== row.instance || current.attempts !== row.attempts) return false;
      current.detached = current.failed = true;
      current.until = 0;
      return true;
    }).catch(this.report);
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
      if (!row.revoked) {
        draft._retry = () => this.run(entry, true);
      }
      draft._discard = () => this.remove(row);
      draft._confirmed = () => this.remove(row);
      topic.onData?.();
    }
    // A reconnect reads the old failed record until the queued retry claims it.
    if (entry.manual && entry.row.detached && row.detached) return;
    if (topic.isP2PType() && (row.detached || (!row.instance && row.published !== false) ||
        (row.instance && topic.instance && row.instance !== topic.instance))) {
      return this.detach(entry);
    }
    if (this.revoked.has(row.topic)) {
      return this.failRevoked(entry);
    }
    if (!entry.removed && !entry.flight && !entry.timer && !row.failed && row.attempts <= this.retries) {
      if (initial && (this.throttled.size || this.pacing)) {
        this.hold(entry, this.reason);
      } else if (!initial && row.throttled) {
        entry.row = row;
        this.throttledUntil = Math.max(this.throttledUntil, Math.min(row.resume || 0, Date.now() + 60000));
        this.hold(entry, row.reason, Date.now() - row.throttled >= THROTTLE_LIMIT);
      } else {
        this.advance(row.topic, !initial);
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
      if (entry?.row.detached) this.notifyPending();
      entry?.topic.discardClientDraft(row.id);
    }).catch(err => {
      if (entry) {
        entry.removed = null;
      }
      this.report(err);
    });
    if (entry) {
      this.release(entry);
      clearTimeout(entry.timer);
      entry.removed = removal;
      this.advance(row.topic);
    }
    return removal;
  }

  schedule(entry) {
    const {row} = entry;
    if (!this.active() || entry.removed || this.throttled.has(entry) || this.recoveries.has(row.topic) ||
        !this.client.isAuthenticated() || (!entry.manual && (row.failed || row.attempts > this.retries))) {
      return;
    }
    const delay = 1000 * 2 ** (entry.manual ? 0 : Math.max(0, row.attempts - 1)) * (0.75 + Math.random() / 2);
    entry.timer = setTimeout(() => {
      entry.timer = null;
      this.run(entry);
    }, globalThis.navigator?.locks ? delay : Math.max(delay, (row.until || 0) - Date.now()));
  }

  run(entry, manual = false) {
    if (entry.flight || entry.removed || !this.active() ||
        (!(manual && entry.row.detached) && (entry.row.revoked || this.revoked.has(entry.row.topic)))) {
      return entry.flight;
    }
    clearTimeout(entry.timer);
    entry.timer = null;
    entry.stuck = false;
    // A button may expedite the head, but must not pass another message in
    // flight or waiting for backoff. Refused/exhausted drafts stay skippable.
    if (manual) {
      entry.manual = true;
      entry.manualInstance = entry.topic.instance;
    }
    const queue = this.waiting(entry.row.topic);
    if (queue[0] !== entry || queue.some(e => e !== entry && e.flight)) {
      if (entry.manual) {
        entry.draft._throttled = 'queued';
        entry.draft._failed = entry.draft._fatal = false;
        entry.topic.onData?.();
      }
      return;
    }
    manual = !!entry.manual;
    entry.manual = false;
    this.release(entry);
    // A Web Lock also covers suspended tabs. In insecure contexts use the IDB
    // claim alone, with a bounded expiry so a crashed page cannot strand a draft.
    const locks = globalThis.navigator?.locks;
    const flight = locks ? locks.request('outbox:' + JSON.stringify(key(entry.row)), {ifAvailable: true}, lock => {
      if (lock) return this.attempt(entry, manual, true);
      if (manual && (entry.row.failed || entry.row.attempts > this.retries)) return this.offerRetry(entry);
      this.schedule(entry);
    }) : this.attempt(entry, manual);
    entry.flight = flight.catch(err => {
      entry.stuck = entry.draft._failed = true;
      entry.topic.onData?.();
      this.report(err);
    }).finally(() => {
      entry.flight = null;
      // Otherwise it has a timer, or waits for the connection.
      if (this.waiting(entry.row.topic)[0] !== entry) this.advance(entry.row.topic);
    });
    return entry.flight;
  }

  async attempt(entry, manual, locked = false) {
    const rebind = manual && entry.row.detached;
    if (!this.active() || entry.removed || (!rebind && this.revoked.has(entry.row.topic))) {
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
      if ((current.revoked && !rebind) || (!locked && current.until > Date.now()) ||
          (!manual && (current.failed || current.attempts > this.retries))) {
        return false;
      }
      current.attempts++;
      current.failed = false;
      if (manual) current.throttled = 0;
      current.waited = false;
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
      if (row.detached) return this.detach(entry);
      if (row.revoked) {
        draft._retry = undefined;
      }
      draft._fatal = row.failed;
      draft._reupload = row.reupload;
      draft._failed = true;
      topic.onData?.();
      return this.schedule(entry);
    }
    draft._failed = draft._fatal = draft._reupload = false;
    topic.onData?.();
    try {
      if (!this.active() || entry.removed || (!rebind && this.revoked.has(entry.row.topic))) {
        throw new Error('Session ended');
      }
      const peer = topic.isP2PType();
      // Confirmation applies only to the chat selected when the user clicked.
      if (rebind && topic.instance !== entry.manualInstance) return this.detach(entry);
      if (peer && !rebind && (row.detached || (!row.instance && row.published !== false) ||
          (topic.instance && row.instance && row.instance !== topic.instance))) {
        return this.detach(entry);
      }
      if (!topic.isSubscribed()) {
        if (peer) {
          const ctrl = await topic.subscribe(undefined, undefined, rebind ? null : row.instance);
          // Only our own successful join may advance other confirmations from the same queue.
          if (rebind && entry.manualInstance !== topic.instance) {
            if (ctrl.params?.instance !== topic.instance) return this.detach(entry);
            for (const pending of this.entries.values()) {
              if (pending.topic === topic && pending.manual && pending.row.detached &&
                  pending.manualInstance === entry.manualInstance) {
                pending.manualInstance = topic.instance;
              }
            }
          }
        } else await topic.subscribe();
        this.sync?.rejoined(topic);
      }
      if (peer) {
        const instance = topic.instance;
        if (!instance || (!rebind && row.instance && instance !== row.instance)) return this.detach(entry);
        if (!row.instance && !rebind) await this.bindBatch(row, instance);
        // Commit the binding and the "may have published" bit before putting any bytes on the wire.
        let bound = false;
        const saved = await update(row, current => {
          if (current.attempts !== row.attempts || current.until !== row.until ||
              (!rebind && (current.failed || current.revoked || (current.instance && current.instance !== instance)))) return false;
          if (rebind && current.instance !== instance) current.payload = rebindPayload(current);
          current.instance = instance;
          current.published = true;
          current.detached = current.revoked = false;
          bound = true;
          return true;
        });
        if (!saved) return this.remove(row);
        if (!bound) return this.detach(entry);
        if (row.payload !== saved.payload) {
          Object.assign(draft, JSON.parse(saved.payload));
          topic.onData?.();
        }
        Object.assign(row, saved);
        if (rebind) {
          this.revoked.delete(row.topic);
          this.notifyPending();
        }
        if (topic.instance !== instance) return this.detach(entry);
      }
      if (!this.active() || entry.removed || this.revoked.has(row.topic) || !this.client.isAuthenticated() || Date.now() >= row.until - this.timeout) {
        throw new Error('Session or claim expired');
      }
      if (!topic.isClientMessageConfirmed(row.id)) {
        // Never serialize the bubble, which can contain upload progress or UI mutations.
        const payload = JSON.parse(row.payload);
        if (peer) payload.head['x-im-instance'] = row.instance;
        await topic.publishMessage({...payload, topic: row.topic, from: row.uid,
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
      if (err.params?.what === 'instance' || row.detached) return this.detach(entry);
      if (this.revoked.has(row.topic)) {
        return this.failRevoked(entry);
      }
      // A declined first invitation is not revocation of an existing
      // subscription. Keep the original draft available for manual retry.
      if (err.code === 403 && topic._readDisabled) {
        // The user has turned reading off and may turn it on again.
        await update(row, current => {
          if (current.attempts !== row.attempts) return false;
          current.attempts = row.attempts = Math.max(0, row.attempts - 1);
          current.until = row.until = 0;
          return true;
        });
        draft._failed = true;
        topic.onData?.();
        return;
      }
      if (!topic._previewPeer && (err.code === 403 || err.code === 404)) {
        if (!topic.isSubscribed() && this.sync) {
          this.sync.revoke(topic);
          return;
        }
        this.sync?.request(topic, true);
      }
      return this.recordFailure(entry, err);
    }
  }

  async recordFailure(entry, err) {
    const {draft, row, topic} = entry;
    const reason = throttleReason(err);
    if (reason) {
      const since = row.throttled || Date.now();
      const waiting = Date.now() - since < THROTTLE_LIMIT;
      const wait = Math.min(60000, Math.max(250, +err.params?.retry_after || 1000));
      await update(row, current => {
        if (current.attempts !== row.attempts) return false;
        // Does not count as an attempt: the outcome is known.
        current.attempts = row.attempts = waiting ?
          Math.min(this.retries, Math.max(0, row.attempts - 1)) : this.retries + 1;
        current.throttled = row.throttled = waiting ? since : 0;
        current.waited = row.waited = !waiting;
        current.reason = row.reason = reason;
        current.resume = Date.now() + wait;
        current.until = row.until = 0;
        return true;
      });
      this.throttledUntil = Math.max(this.throttledUntil, Date.now() + wait);
      if (waiting && !entry.removed && !row.revoked) {
        this.hold(entry, reason);
      } else {
        draft._failed = true;
        topic.onData?.();
      }
      return;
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
      current.throttled = row.throttled = 0;
      current.until = row.until = 0;
      return true;
    });
    this.schedule(entry);
  }
}
