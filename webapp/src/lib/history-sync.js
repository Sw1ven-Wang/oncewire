import { throttleReason } from './outbox.js';

// One volatile history window per topic. Neither "read" nor the largest seen
// sequence number is a completeness cursor. All ranges are half open.
// The most ranges the server returns at once, see max_results.
const PAGE = 100;
const MAX_UNREAD_SPAN = 2000;

async function closeNotifications(name) {
  try {
    const registration = await globalThis.navigator?.serviceWorker?.getRegistration();
    const notifications = await registration?.getNotifications({tag: name});
    notifications?.forEach(notification => notification.close());
  } catch {
    // Notification access may be disabled by the browser.
  }
}
const jitter = ms => ms * (0.8 + Math.random() * 0.4);

export class WorkQueue {
  constructor(limit = 2) {
    this.limit = limit;
    this.waiting = [];
    this.running = 0;
  }

  add(work, priority = false) {
    return new Promise((resolve, reject) => {
      this.waiting[priority ? 'unshift' : 'push']({work, resolve, reject});
      this.next();
    });
  }

  next() {
    if (!this.waiting.length || this.running >= this.limit) {
      return;
    }
    const {work, resolve, reject} = this.waiting.shift();
    this.running++;
    Promise.resolve().then(work).then(resolve, reject).finally(() => {
      this.running--;
      this.next();
    });
  }
}

// getMessagesPage recalculates *all* gaps after a local DB lookup. It cannot
// preserve a bounded request or distinguish an early ctrl from a completed page.
// Count raw packets before SDK cache dedup (an earlier partial page can overlap).
export async function fetchRange(topic, low, hi, timeout = 5000) {
  const seen = new Set();
  let count, expected, complete, timer;
  // The SDK resolves getMeta by request ID. With r2 a live packet in the
  // queried interval cannot stand in for a different, delayed history row.
  const received = () => expected ? expected.every(seq => seen.has(seq)) : seen.size >= count;
  const observe = data => {
    if (data.seq >= low && data.seq < hi) {
      seen.add(data.seq);
      if (received()) {
        complete?.();
      }
    }
  };
  topic.onHistoryData = observe;
  try {
    const ctrl = await topic.getMeta(topic.startMetaQuery().withData(low, hi, PAGE).build());
    count = ctrl.code === 204 ? 0 : ctrl.params?.count;
    if (ctrl.code < 200 || ctrl.code >= 300 || !Number.isInteger(count) || count < 0 ||
        count > hi - low || hi - low > PAGE) {
      throw new Error('Invalid data response');
    }
    expected = ctrl.params?.seqs;
    if (expected !== undefined && (!Array.isArray(expected) || expected.length !== count ||
        new Set(expected).size !== count || expected.some(n => !Number.isInteger(n) || n < low || n >= hi))) {
      throw new Error('Invalid history sequences');
    }
    if (!received()) {
      await new Promise((resolve, reject) => {
        complete = resolve;
        timer = setTimeout(() => reject(new Error('Incomplete history page')), timeout);
      });
    }
    return {count, expected};
  } finally {
    clearTimeout(timer);
    if (topic.onHistoryData === observe) {
      topic.onHistoryData = null;
    }
  }
}

export class HistoryWindow {
  constructor(topic) {
    this.topic = topic;
    this.start = null;
    this.syncedTo = 0;
    this.hidden = new Set();
    this.revision = 0;
    this.seen = new Set();
    this.state = 'idle';
  }

  get olderUnread() {
    return this.topic.unread !== 0 && this.start > Math.max(this.topic.read || 0, this.emptyThrough || 0) + 1;
  }

  // Only scan the certified prefix. Missing rows inside it are known gaps.
  incoming(seq) {
    const msg = this.topic.findMessage(seq);
    return msg && !msg._deleted && !msg.head?.replace && msg.from !== this.topic._tinode.getCurrentUserID();
  }

  firstUnread() {
    if (this.olderUnread || this.topic.unread === 0) {
      return;
    }
    for (let n = Math.max(this.start, (this.topic.read || 0) + 1); n <= this.syncedTo; n++) {
      if (this.incoming(n)) {
        return n;
      }
    }
  }

  displayed(rows) {
    for (const seq of this.seen) {
      if (seq <= this.topic.read) {
        this.seen.delete(seq);
      }
    }
    for (const seq of rows) {
      this.seen.add(seq);
    }
    return this.nextRead();
  }

  nextRead() {
    if (this.olderUnread || this.start === null) {
      return;
    }
    let high;
    for (let n = Math.max(this.start, (this.topic.read || 0) + 1); n <= this.syncedTo; n++) {
      if (this.incoming(n)) {
        if (!this.seen.has(n)) {
          break;
        }
        high = n;
      } else if (this.topic.findMessage(n)?.head?.replace) {
        high = n;
      }
    }
    return high;
  }

  invalidate() {
    this.preview = null;
    this.revision++;
    this.hidden.clear();
    this.syncedTo = (this.start || 1) - 1;
  }

  // Rely on the SDK's sorted message and deletion ranges, clipping to the
  // requested window. Local draft IDs and older, unloaded history don't count.
  gap(low, hi) {
    if (low >= hi) {
      return null;
    }
    for (const gap of this.topic.msgHasMoreMessages(low, hi, true)) {
      let from = Math.max(low, gap.low);
      const end = Math.min(hi, gap.hi);
      while (from < end && this.hidden.has(from)) {
        from++;
      }
      if (from < end) {
        let to = from + 1;
        while (to < end && to - from < PAGE && !this.hidden.has(to)) {
          to++;
        }
        return [from, to];
      }
    }
    return null;
  }

  async fill(active, changed, older = 0) {
    const topic = this.topic;
    if (topic.unread === 0) {
      // A confirmed zero covers older own or invisible rows. A later push
      // should not require reloading the entire conversation to read it.
      this.emptyThrough = topic.seq || 0;
    }
    if (this.positioned === false && topic.seq - this.syncedTo > MAX_UNREAD_SPAN) {
      this.start = null;
      this.seen.clear();
      this.hidden.clear();
      topic.trimHistoryBefore(topic.seq - PAGE + 1);
    }
    if (this.start === null) {
      this.start = Math.max(1, (topic.seq || 0) - PAGE + 1);
      if (topic.unread !== 0 && topic.seq - (topic.read || 0) <= MAX_UNREAD_SPAN) {
        this.start = Math.min(this.start, (topic.read || 0) + 1);
      }
      this.syncedTo = this.start - 1;
    }
    if (older) {
      this.start = Math.max(1, this.start - older);
      this.syncedTo = this.start - 1;
    }
    while (active()) {
      const high = (topic.seq || 0) + 1;
      const range = this.gap(this.syncedTo + 1, high);
      this.syncedTo = range ? range[0] - 1 : high - 1;
      if (!range) {
        return;
      }
      const [from, to] = range;
      const revision = this.revision;
      const {count, expected} = await fetchRange(topic, from, to);
      // A late page from before a deletion or rejoin cannot certify new gaps.
      if (!active() || this.revision !== revision) {
        return;
      }
      // With a full page every sequence must be accounted for. A shorter
      // complete response proves remaining holes invisible for this membership.
      if (count < PAGE) {
        for (let seq = from; seq < to; seq++) {
          if (!topic.findMessage(seq) && !expected?.includes(seq)) {
            this.hidden.add(seq);
          }
        }
      }
      if (this.gap(from, to)) {
        throw new Error('No history progress');
      }
      this.syncedTo = to - 1;
      changed();
    }
  }
}

export default class HistorySync {
  constructor(client, outbox, changed) {
    this.client = client;
    this.outbox = outbox;
    this.changed = changed;
    this.queue = new WorkQueue();
    this.windows = new Map();
    this.revoked = new Set();
    this.reopening = new Map();
    this.periodic();
    client.onChatChanged = topic => {
      if (this.closed) return;
      clearTimeout(this.windows.get(topic.name)?.retry);
      this.windows.delete(topic.name);
      this.revoked.delete(topic.name);
      outbox.revoked.delete(topic.name);
      topic.onInstanceChanged?.();
      outbox.instanceLost(topic);
      if (this.current === topic) queueMicrotask(() => this.request(topic, true));
      this.changed();
    };
  }

  window(topic) {
    if (!this.windows.has(topic.name)) {
      this.windows.set(topic.name, new HistoryWindow(topic));
    }
    return this.windows.get(topic.name);
  }

  periodic() {
    this.timer = setTimeout(() => {
      if (!document.hidden) {
        this.reconcile();
      }
      this.periodic();
    }, jitter(60000));
  }

  reconcile() {
    if (this.closed || !this.client.isAuthenticated()) {
      return;
    }
    const me = this.client.getMeTopic();
    if (!me.isSubscribed()) {
      this.outbox.onTerm('me');
    } else {
      this.refreshCounts();
    }
    if (this.current) {
      this.request(this.current, true);
    }
  }

  // Coalesce message bursts, read receipts and deletes. me.sub contains
  // authoritative counts even for chats whose bodies were never fetched.
  refreshCounts() {
    if (this.closed || this.countTimer) {
      return;
    }
    this.countTimer = setTimeout(async () => {
      this.countTimer = null;
      const me = this.client.getMeTopic();
      if (me.isSubscribed()) {
        try {
          await me.getMeta(me.startMetaQuery().withSub().build());
        } catch {
          // The next foreground reconciliation retries the snapshot.
        }
      }
    }, 2000);
  }

  open(topic) {
    if (this.current !== topic) {
      this.release();
      this.current = topic;
      const win = this.window(topic);
      win.positioned = win.located = false;
      win.divider = undefined;
    }
    return this.request(topic, true);
  }

  // Only direct user actions may retry an evicted subscription. Keep the
  // revoked flag until the server accepts, including during concurrent opens.
  reopen(topic) {
    if (!topic?._revoked || this.closed || !this.client.isAuthenticated()) {
      return;
    }
    if (!this.reopening.has(topic)) {
      const flight = topic.subscribe(undefined, undefined, null).then(() => {
        if (this.closed || this.client.cacheGetTopic(topic.name) !== topic || !topic.isSubscribed()) {
          return;
        }
        if (topic._revoked) {
          this.restoreAccess(topic);
        }
      }).catch(err => {
        if (err.code !== 403 && err.code !== 404) {
          this.outbox.report?.(err);
        }
      }).finally(() => this.reopening.delete(topic));
      this.reopening.set(topic, flight);
    }
    return this.reopening.get(topic);
  }

  restoreAccess(topic) {
    this.revoked.delete(topic.name);
    topic._readDisabled = topic._revoked = topic._deleted = false;
    this.outbox.revoked.delete(topic.name);
    if (topic === this.current) {
      this.open(topic);
    }
    // Messages written before reading was turned off.
    this.outbox.resume?.(topic.name)?.catch(this.outbox.report);
    this.changed();
  }

  release() {
    const win = this.current && this.windows.get(this.current.name);
    if (win) {
      win.preview = null;
      clearTimeout(win.retry);
      win.state = 'idle';
      win.failures = 0;
    }
    this.current = null;
  }

  close() {
    this.closed = true;
    this.release();
    clearTimeout(this.timer);
    clearTimeout(this.countTimer);
    this.windows.clear();
  }

  left(topic) {
    if (this.current === topic) {
      this.release();
    }
    this.windows.delete(topic.name);
    if (topic.isP2PType()) this.outbox.instanceLost(topic, true);
    else this.outbox.revoke(topic.name);
    this.revoked.delete(topic.name);
    this.outbox.revoked.delete(topic.name);
    this.client.cacheRemTopic(topic.name);
    closeNotifications(topic.name);
    this.onGone?.(topic.name);
    this.changed();
  }

  revoke(topic) {
    if (this.closed || this.client.cacheGetTopic(topic.name) !== topic || this.revoked.has(topic.name)) {
      return;
    }
    this.revoked.add(topic.name);
    closeNotifications(topic.name);
    if (!topic.isP2PType()) this.onGone?.(topic.name);
    const win = this.windows.get(topic.name);
    clearTimeout(win?.retry);
    this.windows.delete(topic.name);
    topic.clearHistory();
    if (topic.isP2PType()) this.outbox.instanceLost(topic, true);
    else this.outbox.revoke(topic.name);
    this.refreshCounts();
    this.changed();
  }

  access(topic, acs) {
    if (!acs || this.closed || !topic.isCommType()) {
      return;
    }
    if (!acs.isReader('given') || !acs.isJoiner('given')) {
      this.revoke(topic);
      return;
    }
    if (!acs.isReader('want') && acs.isJoiner()) {
      if (!topic._readDisabled && !topic._revoked) {
        topic._readDisabled = true;
        clearTimeout(this.windows.get(topic.name)?.retry);
        this.windows.delete(topic.name);
        this.changed();
      }
      return;
    }
    if (acs.isReader() && acs.isJoiner() && (this.revoked.has(topic.name) || topic._readDisabled)) {
      this.restoreAccess(topic);
    }
  }

  interrupted(topic) {
    if (topic === this.current) {
      const win = this.window(topic);
      win.state = 'syncing';
      win.invalidate();
      this.changed();
    }
  }

  rejoined(topic) {
    if (topic === this.current) {
      this.request(topic, true);
    } else if (topic.name === 'me') {
      this.meError = false;
      this.changed();
    }
  }

  unavailable(topic, err) {
    if (topic.name === 'me') {
      this.meError = true;
    } else if (err.code === 403 || err.code === 404) {
      this.revoke(topic);
    } else if (topic === this.current) {
      this.window(topic).state = 'error';
    }
    this.changed();
  }

  notify(topic) {
    if (topic !== this.current || topic._revoked || topic._readDisabled || this.closed) {
      return;
    }
    const win = this.window(topic);
    if (win.flight || win.retry || this.outbox.recoveries.has(topic.name)) {
      return;
    }
    if (win.state === 'error') {
      this.request(topic, true);
    } else if (win.start !== null && topic.seq === win.syncedTo + 1 && topic.findMessage(topic.seq)) {
      win.syncedTo++;
      this.changed();
    } else if (topic.seq > win.syncedTo) {
      this.request(topic);
    }
  }

  async metadata(topic) {
    const instance = topic.instance;
    // A sub ack does not imply its bundled metadata has arrived. Always ask
    // separately for the upper bound, including background outbox attachments.
    await topic.getMeta(topic.startMetaQuery().withDesc().build());
    if (instance === topic.instance && topic === this.current && !topic._revoked && !topic._readDisabled && !this.closed) {
      await topic.getMeta(topic.startMetaQuery().withSub().withAux().build());
      // The log of deletions comes in pages.
      // On its own: a combined request is over after the first of the replies.
      for (let since = topic.deletionsSince(); instance === topic.instance && topic === this.current && !topic._revoked && !topic._readDisabled && !this.closed;) {
        topic._delPage = 0;
        await topic.getMeta(topic.startMetaQuery().withDel(since).build());
        // MySQL completes the last deletion. Older servers may split it, so
        // request it again there even if merging made the page look short.
        const next = topic.deletionsSince();
        if (!topic._delPage || next <= since) {
          topic._delPage = 0;
          break;
        }
        since = next;
      }
    }
  }

  // Near targets extend the continuous window. For a distant reference load
  // one separate page, without treating the intervening history as known.
  async locate(topic, seq) {
    const win = this.windows.get(topic.name);
    const active = () => !this.closed && this.current === topic && this.windows.get(topic.name) === win &&
      topic.isSubscribed() && !topic._revoked && !topic._readDisabled;
    if (!win || !Number.isSafeInteger(seq) || seq <= 0 || seq > topic.seq) {
      return false;
    }
    // fetchRange installs a per-topic observer, so serialize with existing work.
    while (active() && win.flight) {
      await win.flight;
    }
    if (!active() || win.start === null || win.retry) {
      return false;
    }
    if (seq < win.start && !(win.preview && seq >= win.preview.low && seq < win.preview.hi)) {
      if (win.start - seq <= PAGE) {
        await this.request(topic, false, PAGE);
      } else {
        const low = Math.max(1, seq - PAGE / 2);
        await this.request(topic, false, 0, {low, hi: low + PAGE, seq});
      }
    }
    const msg = topic.findMessage(seq);
    return !!(active() && msg && !msg._deleted && !msg.head?.replace &&
      (seq >= win.start || (win.preview && seq >= win.preview.low && seq < win.preview.hi)));
  }

  request(topic, metadata = false, older = 0, preview = null) {
    if (this.closed || topic !== this.current || topic._revoked || topic._readDisabled ||
        this.outbox.recoveries.has(topic.name) || !this.client.isAuthenticated()) {
      return;
    }
    const win = this.window(topic);
    if (win.flight) {
      win.again = win.again || metadata;
      win.older = Math.max(win.older || 0, older);
      return win.flight;
    }
    const active = () => !this.closed && this.current === topic && this.windows.get(topic.name) === win &&
      this.client.isAuthenticated() && !topic._revoked && !this.outbox.recoveries.has(topic.name);
    clearTimeout(win.retry);
    win.retry = null;
    win.state = 'syncing';
    let extend = older, joined = false;
    win.flight = this.queue.add(async () => {
      if (!active()) {
        return;
      }
      const joining = !topic.isSubscribed();
      if (joining) {
        win.invalidate();
        await topic.subscribe();
        if (!topic.isSubscribed()) {
          throw new Error('Not attached');
        }
        joined = true;
      }
      metadata ||= joining;
      if (active() && metadata) {
        await this.metadata(topic);
        metadata = false;
      }
      if (active() && topic.isSubscribed()) {
        // When paging reaches the preview, join the two ranges in one pass.
        if (older && win.preview && win.start - older <= win.preview.hi) {
          older = Math.max(older, win.start - win.preview.low);
        }
        // A multi-page prepend is a single visual update. Protocol pages
        // still use the same bounded queries and completion checks.
        const filled = win.fill(() => active() && topic.isSubscribed(), () => {
          if (older <= PAGE) {
            topic.onData?.();
            this.changed();
          }
        }, older);
        // The window has been extended already: a retry must only fill it.
        extend = 0;
        await filled;
        if (active() && older > PAGE) {
          topic.onData?.();
        }
      }
      if (active() && preview && topic.isSubscribed()) {
        const revision = win.revision;
        await fetchRange(topic, preview.low, preview.hi);
        const target = topic.findMessage(preview.seq);
        if (active() && revision === win.revision && target && !target._deleted && !target.head?.replace) {
          win.preview = preview;
          topic.onData?.();
        }
      }
      if (active()) {
        if (win.preview && win.preview.low >= win.start) {
          win.preview = null;
        }
        if (!win.positioned || (older && !win.divider && !win.olderUnread)) {
          if (win.positioned && older) {
            win.located = true;
          }
          win.divider = win.firstUnread();
          win.positioned = true;
        }
        win.state = 'idle';
        win.failures = win.refusals = 0;
        if (joining) {
          this.outbox.resume(topic.name).catch(this.outbox.report);
        }
      }
    }, true).catch(err => {
      if (!active()) {
        return;
      }
      if (err.code === 403 || err.code === 404) {
        this.revoke(topic);
        return;
      }
      if (err.code === 409 && err.params?.what === 'instance') {
        topic._resetSub();
        this.outbox.instanceLost(topic, true);
        topic.clearHistory();
        this.revoked.add(topic.name);
        win.state = 'error';
        this.refreshCounts();
        return;
      }
      if (err.code === 409 && err.params?.what !== 'cmid') {
        topic._resetSub();
      }
      const progress = win.start + ':' + win.syncedTo;
      if (progress !== win.refusedAt) {
        win.refusals = 0;
        win.refusedAt = progress;
      }
      if (throttleReason(err) && (win.refusals = (win.refusals || 0) + 1) <= 30) {
        // The server is busy and says when to come back. What has been loaded stays.
        const wait = Math.min(60000, Math.max(250, +err.params?.retry_after || 1000));
        // Requests which have come in the meantime are included.
        const again = metadata || win.again, more = Math.max(extend, win.older || 0);
        win.retry = setTimeout(() => this.request(topic, again, more, preview), wait * (1 + Math.random() / 4));
        if (joined) {
          // Sending does not have to wait for the history.
          this.outbox.resume(topic.name).catch(this.outbox.report);
        }
        return;
      }
      win.failures = (win.failures || 0) + 1;
      if (win.failures <= 3) {
        win.retry = setTimeout(() => this.request(topic, true), jitter(500 * 2 ** (win.failures - 1)));
      } else {
        win.state = 'error';
        win.failures = win.refusals = 0;
      }
    }).finally(() => {
      win.flight = null;
      if (active()) {
        this.changed();
        const again = win.again, earlier = win.older;
        win.again = win.older = 0;
        if (!win.retry && win.state !== 'error' && (again || earlier || topic.seq > win.syncedTo)) {
          this.request(topic, again, earlier);
        }
      }
    });
    this.changed();
    return win.flight;
  }
}
