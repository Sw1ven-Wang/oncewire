import { Tinode, AccessMode } from 'tinode-sdk';
import HistorySync, { fetchRange, HistoryWindow, WorkQueue } from './history-sync.js';

let client, topic, win;
const push = seq => topic._routeData({seq, ts: new Date(), from: 'usrPeer', content: String(seq), topic: topic.name});
const done = count => ({code: 208, params: {what: 'data', count}});
const fill = older => win.fill(() => true, () => {}, older);

beforeEach(() => {
  jest.useFakeTimers();
  client = new Tinode({memoryOnly: true, transport: 'ws'});
  client._authenticated = true;
  client._myUID = 'usrMe';
  client.note = jest.fn();
  topic = client.getTopic('grpTest');
  topic._attached = true;
  win = new HistoryWindow(topic);
  win.start = 1;
});
afterEach(() => jest.useRealTimers());

test('42 before 41 advances only after 41 arrives even if ctrl arrives first', async () => {
  win.syncedTo = 40;
  push(42);
  topic.getMeta = jest.fn(async ({data}) => {
    expect(data).toEqual({since: 41, before: 42, limit: 100});
    setTimeout(() => push(41), 50);
    return done(1);
  });
  const pending = fill();
  await jest.advanceTimersByTimeAsync(49);
  expect(win.syncedTo).toBe(40);
  await jest.advanceTimersByTimeAsync(1);
  await pending;
  expect(win.syncedTo).toBe(42);
});

test('verified empty and deleted ranges do not loop, membership invalidates only invisible holes', async () => {
  topic.seq = 8;
  topic._processDelMessages(1, [{low: 1, hi: 5}, {low: 8}]);
  topic.getMeta = jest.fn().mockResolvedValue({code: 204});
  await fill();
  await fill();
  expect(win.syncedTo).toBe(8);
  expect(topic.getMeta).toHaveBeenCalledTimes(1);
  expect(topic.getMeta.mock.calls[0][0].data).toMatchObject({since: 5, before: 8});
  win.invalidate();
  await fill();
  expect(topic.getMeta).toHaveBeenCalledTimes(2);
});

test('1000 offline + 100 live, reverse history pages, duplicates and soft/hard deletions', async () => {
  topic.seq = 1000;
  const invisible = new Set([21, 55, 982]);
  topic._processDelMessages(3, [{low: 700, hi: 705}]);
  topic.getMeta = jest.fn(async ({data: {since, before, limit}}) => {
    expect(before - since).toBeLessThanOrEqual(limit);
    expect(limit).toBeLessThanOrEqual(100);
    if (since === 1) {
      for (let i = 1100; i > 1000; i--) {
        push(i);
      }
    }
    let count = 0;
    for (let i = before - 1; i >= since; i--) {
      if (!invisible.has(i)) {
        push(i);
        count++;
      }
    }
    push(before - 1);
    return done(count);
  });
  await fill();
  const seqs = [];
  topic.messages(m => seqs.push(m.seq));
  expect(seqs).toEqual(Array.from({length: 1100}, (_, i) => i + 1)
    .filter(i => !invisible.has(i) && (i < 700 || i >= 705)));
  expect(win.syncedTo).toBe(1100);
  expect(topic.getMeta.mock.calls.length).toBeLessThanOrEqual(11);
  expect(topic.read).toBe(0);
});

test('new page starts at tail and an older page can overlap live traffic', async () => {
  win = new HistoryWindow(topic);
  topic.seq = 500;
  topic.unread = 0;
  topic.getMeta = jest.fn(async ({data}) => {
    if (data.since < 401) {
      push(502);
    }
    for (let i = data.since; i < data.before; i++) {
      push(i);
    }
    return done(data.before - data.since);
  });
  await fill();
  expect(win.start).toBe(401);
  await fill(24);
  expect(win.start).toBe(377);
  expect(win.syncedTo).toBe(502);
  expect(topic.findMessage(501)).toBeDefined();
});

test('partial failure cannot certify holes, next attempt requests only missing rows', async () => {
  topic.seq = 3;
  topic.getMeta = jest.fn().mockImplementationOnce(async () => {
    push(3);
    throw new Error('offline');
  }).mockImplementationOnce(async ({data}) => {
    expect(data.before).toBe(3);
    push(1);
    push(2);
    return done(2);
  });
  await expect(fill()).rejects.toThrow('offline');
  expect(win.syncedTo).toBe(0);
  await fill();
  expect(win.syncedTo).toBe(3);
});

test('duplicate packet cannot satisfy a missing data frame', async () => {
  topic.getMeta = jest.fn(async () => {
    push(1);
    push(1);
    return done(2);
  });
  const pending = expect(fetchRange(topic, 1, 3, 100)).rejects.toThrow('Incomplete');
  await jest.advanceTimersByTimeAsync(101);
  await pending;
});

test('two active jobs maximum and selected topic jumps the queue', async () => {
  const queue = new WorkQueue();
  let max = 0, running = 0;
  const order = [];
  const jobs = [1, 2, 3, 4, 5].map(n => queue.add(async () => {
    max = Math.max(max, ++running);
    order.push(n);
    await new Promise(resolve => setTimeout(resolve, 50));
    running--;
  }, n === 5));
  await jest.advanceTimersByTimeAsync(160);
  await Promise.all(jobs);
  expect(max).toBe(2);
  expect(order).toEqual([1, 2, 5, 3, 4]);
});

function manager() {
  return new HistorySync(client, {revoked: new Set(), recoveries: new Map(), revoke: jest.fn(),
    resume: jest.fn().mockResolvedValue()}, jest.fn());
}

test('background attachment still fetches desc, sub, aux, del, and retries stop without progress', async () => {
  const sync = manager();
  topic.getMeta = jest.fn().mockRejectedValue({code: 503});
  await sync.open(topic);
  await jest.advanceTimersByTimeAsync(20000);
  expect(topic.getMeta).toHaveBeenCalledTimes(4);
  expect(sync.window(topic).state).toBe('error');
  topic.getMeta.mockResolvedValue({desc: {}});
  await sync.request(topic, true);
  expect(topic.getMeta.mock.calls.slice(-3).map(c => c[0].what)).toEqual(['desc', 'sub aux', 'del']);
  expect(sync.window(topic).state).toBe('idle');
  sync.close();
});

test('revocation removes history and prevents late data and retries', async () => {
  const sync = manager();
  push(1);
  topic.getMeta = jest.fn().mockRejectedValue({code: 403});
  await sync.open(topic);
  push(2);
  await sync.request(topic, true);
  expect(topic.findMessage(1)).toBeUndefined();
  expect(topic.findMessage(2)).toBeUndefined();
  expect(sync.outbox.revoke).toHaveBeenCalledWith(topic.name);
  expect(topic.getMeta).toHaveBeenCalledTimes(1);
  sync.close();
});

test('r2 response must wait for its exact sequence set despite live messages in range', async () => {
  topic.seq = 5;
  topic.getMeta = jest.fn(async () => {
    push(1);
    push(3);
    setTimeout(() => push(5), 50);
    return {code: 208, params: {count: 2, seqs: [5, 1]}};
  });
  const pending = fill();
  await jest.advanceTimersByTimeAsync(49);
  expect(win.syncedTo).toBe(0);
  await jest.advanceTimersByTimeAsync(1);
  await pending;
  expect(win.syncedTo).toBe(5);
  expect([...win.hidden]).toEqual([2, 4]);
  await fill();
  expect(topic.getMeta).toHaveBeenCalledTimes(1);
});

test.each([[2, 2], [1, 3], [1]])('invalid sequence list cannot certify a gap %j', async (...values) => {
  topic.seq = 2;
  topic.getMeta = jest.fn().mockResolvedValue({code: 208, params: {count: 2, seqs: values}});
  await expect(fill()).rejects.toThrow('Invalid history sequences');
  expect(win.syncedTo).toBe(0);
});

test('term recovery rechecks gaps from the loaded window even after a newer live push', async () => {
  const sync = manager();
  [1, 2, 3].forEach(push);
  topic.getMeta = jest.fn(async ({data}) => {
    if (data) {
      expect(data).toEqual({since: 4, before: 6, limit: 100});
      push(5);
      push(4);
      return done(2);
    }
    return {};
  });
  await sync.open(topic);
  sync.interrupted(topic);
  sync.outbox.recoveries.set(topic.name, {});
  push(6);
  sync.notify(topic);
  sync.outbox.recoveries.delete(topic.name);
  sync.rejoined(topic);
  await sync.window(topic).flight;
  expect(sync.window(topic).syncedTo).toBe(6);
  expect(topic.findMessage(4)).toBeDefined();
  expect(topic.getMeta.mock.calls.map(([q]) => q.what)).toEqual([
    'desc', 'sub aux', 'del', 'desc', 'sub aux', 'del', 'data'
  ]);
  sync.close();
});

test('a page completed after membership changed cannot certify invisible rows', async () => {
  topic.seq = 4;
  topic.getMeta = jest.fn().mockResolvedValue(done(0));
  const pending = fill();
  win.invalidate();
  await pending;
  expect(win.hidden.size).toBe(0);
  expect(win.syncedTo).toBe(0);
  await fill();
  expect(topic.getMeta).toHaveBeenCalledTimes(2);
  expect(win.syncedTo).toBe(4);
});

test.each([[1000, 1], [2000, 1], [2001, 1902]])('open %i unread with bounded history', async (seq, start) => {
  topic.seq = seq;
  topic.unread = 1000;
  topic.getMeta = jest.fn(async ({data}) => {
    for (let n = data.since; n < data.before; n++) push(n);
    return done(data.before - data.since);
  });
  const window = new HistoryWindow(topic);
  await window.fill(() => true, () => {});
  expect(window.start).toBe(start);
  expect(window.olderUnread).toBe(seq > 2000);
  expect(window.firstUnread()).toBe(seq > 2000 ? undefined : 1);
});

test('jumping leaves a gap, scrolling covers it, own and invisible rows are skipped', async () => {
  push(1);
  topic._routeData({seq: 2, ts: new Date(), from: 'usrMe', content: 'mine', topic: topic.name});
  push(4);
  push(5);
  topic.getMeta = jest.fn().mockResolvedValue(done(0));
  await fill();
  expect(win.displayed([1, 5])).toBe(1);
  expect(win.displayed([4])).toBe(5);
});

test('counts are coalesced for two seconds including trailing changes', async () => {
  const sync = manager();
  const me = client.getMeTopic();
  me._attached = true;
  me.getMeta = jest.fn();
  sync.refreshCounts();
  await jest.advanceTimersByTimeAsync(1900);
  sync.refreshCounts();
  expect(me.getMeta).not.toHaveBeenCalled();
  await jest.advanceTimersByTimeAsync(100);
  sync.refreshCounts();
  await jest.advanceTimersByTimeAsync(2000);
  expect(me.getMeta).toHaveBeenCalledTimes(2);
  sync.close();
});

test('disabling own read is reversible and does not fail drafts', () => {
  const sync = manager();
  sync.window(topic);
  sync.access(topic, new AccessMode({given: 'JRW', want: 'JW', mode: 'JW'}));
  expect(topic._readDisabled).toBe(true);
  expect(sync.outbox.revoke).not.toHaveBeenCalled();
  sync.access(topic, new AccessMode({given: 'JRW', want: 'JRW', mode: 'JRW'}));
  expect(topic._readDisabled).toBe(false);
  sync.close();
});

test('voluntary exit clears revoked state even when gone preceded ack', async () => {
  const sync = manager();
  client.onTopicRevoked = t => sync.revoke(t);
  client.onTopicLeft = t => sync.left(t);
  client.leave = jest.fn(async () => {
    client.getMeTopic()._routePres({what: 'gone', src: topic.name});
    return {code: 200};
  });
  await topic.leave(true);
  expect(client.isTopicCached(topic.name)).toBe(false);
  expect(sync.revoked.has(topic.name)).toBe(false);
  expect(client.getTopic(topic.name)).not.toBe(topic);
  sync.close();
});

test('delete clears cache and a new instance can subscribe without reloading', async () => {
  const sync = manager();
  client.onTopicLeft = t => sync.left(t);
  client.delTopic = jest.fn().mockResolvedValue({code: 200});
  await topic.delTopic(true);
  const fresh = client.getTopic(topic.name);
  expect(fresh).not.toBe(topic);
  fresh.subscribe = jest.fn(async () => { fresh._attached = true; });
  fresh.getMeta = jest.fn().mockResolvedValue({});
  await sync.open(fresh);
  expect(fresh.subscribe).toHaveBeenCalledTimes(1);
  expect(sync.window(fresh).state).toBe('idle');
  sync.close();
});

test('revocation closes system notifications only for this conversation', async () => {
  const close = jest.fn();
  const getNotifications = jest.fn().mockResolvedValue([{close}]);
  const previous = Object.getOwnPropertyDescriptor(globalThis, 'navigator');
  Object.defineProperty(globalThis, 'navigator', {configurable: true,
    value: {serviceWorker: {getRegistration: async () => ({getNotifications})}}});
  const sync = manager();
  try {
    sync.revoke(topic);
    await jest.advanceTimersByTimeAsync(0);
    expect(getNotifications).toHaveBeenCalledWith({tag: topic.name});
    expect(close).toHaveBeenCalledTimes(1);
  } finally {
    sync.close();
    if (previous) Object.defineProperty(globalThis, 'navigator', previous);
    else delete globalThis.navigator;
  }
});

test('a missing count cannot allow a jump over unloaded history', async () => {
  topic.seq = 3000;
  topic.read = 1;
  topic.unread = undefined;
  const window = new HistoryWindow(topic);
  window.start = 2901;
  window.syncedTo = 3000;
  push(3000);
  expect(window.displayed([3000])).toBeUndefined();
});

test('reopening after a long absence bounds the initial fetch even with an older cached window', async () => {
  const sync = manager();
  topic.getMeta = jest.fn(async ({data}) => {
    if (!data) return {};
    for (let i = data.since; i < data.before; i++) push(i);
    return done(data.before - data.since);
  });
  push(1);
  await sync.open(topic);
  sync.release();
  topic.seq = 5000;
  topic.unread = 1000;
  await sync.open(topic);
  expect(sync.window(topic).start).toBe(4901);
  expect(topic.findMessage(1)).toBeUndefined();
  expect(topic.getMeta.mock.calls.filter(([q]) => q.data)).toHaveLength(1);
  sync.close();
});

function replace(seq, original, webrtc) {
  topic._routeData({seq, ts: new Date(seq * 1000), from: 'usrPeer', content: 'v' + seq,
    head: {replace: ':' + original, webrtc}, topic: topic.name});
}

test('rendering edited 120 at 150 preserves binary search and cannot hide unread 121–149', async () => {
  topic.read = 100;
  win.start = 101;
  win.syncedTo = 100;
  for (let i = 101; i <= 200; i++) i === 150 ? replace(i, 120) : push(i);
  await fill();
  const cached = topic.findMessage(150);
  const original = topic.findMessage(120);
  const rows = [];
  topic.messages(m => rows.push(m));
  expect(rows.find(m => m.seq === 120)).toMatchObject({content: 'v150', ts: original.ts, _origSeq: 150});
  expect(cached).toMatchObject({seq: 150, ts: new Date(150000)});
  expect(topic.findMessage(121)).toBeDefined();
  expect(win.displayed(rows.map(m => m.seq).filter(n => n <= 120 || n >= 151))).toBe(120);
});

test.each([true, false])('successive call or edit replacements never block the tail, call=%s', async call => {
  push(1);
  replace(2, 1, call ? 'accepted' : undefined);
  replace(3, 1, call ? 'finished' : undefined);
  await fill();
  expect(win.displayed([])).toBeUndefined();
  expect(win.displayed([1])).toBe(3);
  push(4);
  await fill();
  expect(win.displayed([4])).toBe(4);
});

test('editing an unloaded original has no divider and can be read without a visible row', async () => {
  topic.read = 500;
  win.start = 501;
  win.syncedTo = 500;
  replace(501, 100);
  await fill();
  expect(win.firstUnread()).toBeUndefined();
  expect(win.displayed([])).toBe(501);
  push(502);
  await fill();
  expect(win.firstUnread()).toBe(502);
});

test('only explicit reopening can attempt one subscription after eviction', async () => {
  const sync = manager();
  sync.current = topic;
  sync.revoke(topic);
  topic.subscribe = jest.fn().mockRejectedValueOnce({code: 403}).mockImplementation(async () => {
    topic._attached = true;
  });
  topic.getMeta = jest.fn().mockResolvedValue({});
  await sync.open(topic);
  expect(topic.subscribe).not.toHaveBeenCalled();
  await sync.reopen(topic);
  expect(topic.subscribe).toHaveBeenCalledTimes(1);
  expect(topic._revoked).toBe(true);
  await sync.reopen(topic);
  expect(topic._revoked).toBe(false);
  expect(sync.revoked.has(topic.name)).toBe(false);
  expect(sync.outbox.revoked.has(topic.name)).toBe(false);
  sync.close();
});

test('leaving or losing a chat reports it once, a stale instance does not', () => {
  const sync = manager();
  sync.onGone = jest.fn();
  sync.revoke(topic);
  sync.revoke(topic);
  expect(sync.onGone.mock.calls).toEqual([[topic.name]]);
  sync.left(topic);
  expect(sync.onGone).toHaveBeenCalledTimes(2);
  client.getTopic(topic.name);
  sync.revoke(topic);
  expect(sync.onGone).toHaveBeenCalledTimes(2);
  sync.close();
});

test('late failure from an exited topic cannot revoke its replacement', () => {
  const sync = manager();
  sync.left(topic);
  const next = client.getTopic(topic.name);
  sync.revoke(topic);
  expect(sync.revoked.has(next.name)).toBe(false);
  sync.close();
});

test.each([true, false])('jump loads earlier history and exposes the target, cached=%s', async cached => {
  const sync = manager();
  topic.seq = topic.read = 150;
  topic.unread = 0;
  topic.getMeta = jest.fn(async ({data}) => {
    if (!data) return {};
    for (let n = data.since; n < data.before; n++) push(n);
    return done(data.before - data.since);
  });
  await sync.open(topic);
  if (cached) push(5);
  expect(sync.window(topic).start).toBe(51);
  expect(await sync.locate(topic, 5)).toBe(true);
  expect(sync.window(topic).start).toBeLessThanOrEqual(5);
  expect(topic.findMessage(5)).toBeDefined();
  expect(sync.window(topic).syncedTo).toBe(150);
  expect(client.note).not.toHaveBeenCalled();
  sync.close();
});

test('distant jump fetches a bounded page and keeps the unread barrier', async () => {
  const sync = manager();
  topic.seq = 5000;
  topic.unread = 1000;
  topic.getMeta = jest.fn(async ({data}) => {
    if (!data) return {};
    for (let n = data.since; n < data.before; n++) push(n);
    return done(data.before - data.since);
  });
  await sync.open(topic);
  const current = sync.window(topic);
  expect(await sync.locate(topic, 200)).toBe(true);
  expect(current.preview.low).toBeLessThanOrEqual(200);
  expect(current.preview.hi).toBeGreaterThan(200);
  expect(current.preview.hi).toBeLessThan(current.start);
  expect(current.start).toBe(4901);
  expect(current.displayed([200, 5000])).toBeUndefined();
  expect(topic.getMeta.mock.calls.filter(([q]) => q.data)).toHaveLength(2);
  sync.close();
});

test('an unavailable distant reference cannot expose a duplicate or empty history section', async () => {
  const sync = manager();
  topic.seq = topic.read = 600;
  topic.unread = 0;
  topic.getMeta = jest.fn(async ({data}) => {
    if (!data) return {};
    if (data.before < 501) return done(0);
    for (let n = data.since; n < data.before; n++) push(n);
    return done(data.before - data.since);
  });
  await sync.open(topic);
  expect(await sync.locate(topic, 50)).toBe(false);
  expect(sync.window(topic).preview).toBeFalsy();
  sync.close();
});

test.each(['missing', 'late'])('rejoin without new messages keeps the read barrier when the count is %s', async mode => {
  Object.assign(topic, {seq: 300, read: 14, unread: 286});
  topic.clearHistory();
  Object.assign(topic, {_revoked: false, _attached: true});
  topic._processMetaDesc({seq: 300, read: 14});
  win = new HistoryWindow(topic);
  topic.getMeta = jest.fn(async ({data: {since, before}}) => {
    for (let seq = since; seq < before; seq++) {
      push(seq);
    }
    return done(before - since);
  });
  await fill();
  if (mode === 'late') {
    topic._routeMeta({topic: topic.name, desc: {seq: 300, read: 14, unread: 286}});
    expect(topic.unread).toBe(286);
  }
  expect(win.start).toBe(15);
  expect(win.firstUnread()).toBe(15);
  // Only the last page was displayed: 15-200 must stay unread.
  expect(win.displayed(Array.from({length: 100}, (_, i) => 201 + i))).toBeUndefined();
});

test('a busy server decides when to continue loading history', async () => {
  const sync = manager();
  clearTimeout(sync.timer); // the periodic check needs a document
  topic.getMeta = jest.fn().mockRejectedValue({code: 503, params: {what: 'overload', retry_after: 5000}});
  await sync.open(topic);
  await jest.advanceTimersByTimeAsync(4900);
  expect(topic.getMeta).toHaveBeenCalledTimes(1);
  await jest.advanceTimersByTimeAsync(40000);
  expect(topic.getMeta.mock.calls.length).toBeGreaterThan(5);
  expect(sync.window(topic).state).not.toBe('error');
  topic.getMeta.mockResolvedValue({desc: {}});
  await jest.advanceTimersByTimeAsync(7000);
  expect(sync.window(topic).state).toBe('idle');
  sync.close();
});

test('refused older history extends the window once and gives up in the end', async () => {
  const sync = manager();
  clearTimeout(sync.timer); // the periodic check starts over
  topic.seq = 100000;
  topic.unread = 0;
  topic.getMeta = jest.fn(async ({data}) => {
    if (!data) return {};
    for (let n = data.since; n < data.before; n++) push(n);
    return done(data.before - data.since);
  });
  await sync.open(topic);
  const win = sync.window(topic);
  expect(win.start).toBe(99901);
  const busy = {code: 503, params: {what: 'overload', retry_after: 1000}};
  let pages = 0;
  topic.getMeta = jest.fn(async ({data}) => {
    if (!data) return {};
    pages++;
    throw busy;
  });
  const pending = sync.request(topic, false, 1000);
  // Must not get lost while the page is on its way.
  sync.request(topic, true);
  await pending;
  expect(win.start).toBe(98901);
  await jest.advanceTimersByTimeAsync(20000);
  expect(win.start).toBe(98901);
  expect(topic.getMeta.mock.calls.some(([q]) => q.what === 'desc')).toBe(true);
  await jest.advanceTimersByTimeAsync(60000);
  expect(win.start).toBe(98901);
  expect(win.state).toBe('error');
  expect(pages).toBeLessThan(40);
  sync.close();
});

test('a deletion missed before a later one is requested and applied', async () => {
  [1, 2, 3].forEach(push);
  const log = [{id: 1, low: 1}, {id: 2, low: 2}];
  const since = [];
  topic.getMeta = jest.fn(async ({del}) => {
    if (!del) return {code: 200};
    since.push(del.since);
    const rows = log.filter(r => r.id >= (del.since || 0));
    if (rows.length) topic._routeMeta({topic: topic.name, del: {clear: rows.at(-1).id, delseq: rows.map(({low}) => ({low}))}});
    return {code: 200};
  });
  // The first notification was lost with the connection.
  topic._routePres({what: 'del', clear: 2, delseq: [{low: 2}]});
  expect(topic.findMessage(1)._deleted).toBeFalsy();
  const sync = new HistorySync(client, {recoveries: new Map(), revoked: new Set()}, () => {});
  sync.current = topic;
  await sync.metadata(topic);
  expect(topic.findMessage(1)?.content).toBeUndefined();
  await sync.metadata(topic);
  // The second request checks that nothing is left of the last deletion.
  expect(since).toEqual([1, 2, 3]);
  sync.close();
});

test('clearing for everybody removes only what the server has deleted', async () => {
  [1, 2, 3].forEach(push);
  client.delMessages = jest.fn(async () => ({code: 200, params: {del: 1, delseq: [{low: 3}]}}));
  await topic.delMessagesAll(true);
  expect(topic.findMessage(1).content).toBe('1');
  expect(topic.findMessage(3)?.content).toBeUndefined();
  client.delMessages.mockResolvedValue({code: 200, params: {del: 2, delseq: null}});
  await topic.delMessagesAll(true);
  expect(topic.findMessage(1).content).toBe('1');
});

test('a long log of deletions is read to the end at once', async () => {
  const log = Array.from({length: 2500}, (_, i) => ({id: i + 1, low: i + 1}));
  topic.getMeta = jest.fn(async ({del}) => {
    const rows = del ? log.filter(r => r.id >= del.since).slice(0, 1024) : [];
    // The other parts of a combined request are answered first.
    if (rows.length) topic._routeMeta({topic: topic.name, del: {clear: rows.at(-1).id, delseq: rows.map(({low}) => ({low}))}});
    return {code: 200};
  });
  const sync = manager();
  clearTimeout(sync.timer);
  sync.current = topic;
  await sync.metadata(topic);
  expect(topic.deletionsSince()).toBe(2501);
  sync.close();
});

test('a full page of merged ranges does not end the reading', async () => {
  // Two messages per deletion, a deletion is split between the pages.
  const log = Array.from({length: 2501}, (_, i) => ({id: Math.floor(i / 2) + 1, low: i + 1}));
  const seen = new Set();
  topic.getMeta = jest.fn(async ({del}) => {
    const rows = del ? log.filter(r => r.id >= del.since).slice(0, 1001) : [];
    rows.forEach(r => seen.add(r.low));
    if (rows.length) {
      topic._routeMeta({topic: topic.name, del: {clear: rows.at(-1).id, delseq: [{low: rows[0].low, hi: rows.at(-1).low + 1}]}});
    }
    return {code: 200};
  });
  const sync = manager();
  clearTimeout(sync.timer);
  sync.current = topic;
  await sync.metadata(topic);
  expect(seen.size).toBe(2501);
  expect(topic.deletionsSince()).toBe(1252);
  sync.close();
});

test('a partially deleted edit falls back to the newest remaining version', async () => {
  push(1);
  replace(2, 1);
  replace(3, 1);
  expect(topic.displayMessage(1).content).toBe('v3');
  client.delMessages = jest.fn(async () => ({code: 200, params: {del: 1, delseq: [{low: 3}]}}));
  const result = await topic.delMessagesEdits(1, true);
  expect(topic.findMessage(3)._deleted).toBe(true);
  expect(topic.displayMessage(1).content).toBe('v2');
  expect(result.retained).toBe(true);
  topic._routePres({what: 'del', clear: 2, delseq: [{low: 2}]});
  expect(topic.displayMessage(1).content).toBe('1');
});

test('a deletion range removes edits of multiple originals during catch-up', () => {
  push(1); push(2);
  replace(3, 2); replace(4, 1); replace(5, 2);
  topic._routeMeta({del: {clear: 1, delseq: [{low: 4, hi: 6}]}});
  expect(topic.displayMessage(1).content).toBe('1');
  expect(topic.displayMessage(2).content).toBe('v3');
});

test('an oversized complete deletion must not hide the next deletion', async () => {
  push(2049); push(2050);
  topic._delSynced = 1;
  const rows = Array.from({length: 1025}, (_, i) => ({low: 2 * i + 1}));
  topic.getMeta = jest.fn(async ({del}) => {
    if (del?.since === 2) topic._routeMeta({del: {clear: 2, complete: true, delseq: rows}});
    if (del?.since === 3) topic._routeMeta({del: {clear: 3, complete: true, delseq: [{low: 2050}]}});
    return {code: 200};
  });
  const sync = manager();
  clearTimeout(sync.timer);
  sync.current = topic;
  await sync.metadata(topic);
  expect(topic.findMessage(2049)._deleted).toBe(true);
  expect(topic.findMessage(2050)._deleted).toBe(true);
  expect(topic.deletionsSince()).toBe(4);
  sync.close();
});

test('an old deletion walk cannot request the next page in the replacement chat', async () => {
  topic = client.getTopic('usrPeer');
  topic._acceptInstance('old');
  const sync = manager();
  sync.current = topic;
  const pages = [];
  topic.getMeta = jest.fn(async ({del}) => {
    if (!del) return;
    pages.push(del.since);
    if (pages.length === 1) {
      topic.instance = 'new';
      // The new chat has already received its own first deletion page.
      topic._routeMeta({del: {clear: 5, complete: true, delseq: [{low: 1}]}});
    }
  });
  await sync.metadata(topic);
  expect(topic.deletionsSince()).toBe(6);
  expect(pages).toEqual([1]);
  sync.close();
});
