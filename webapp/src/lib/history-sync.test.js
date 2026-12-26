import { Tinode } from 'tinode-sdk';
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
  expect(topic.getMeta.mock.calls.slice(-2).map(c => c[0].what)).toEqual(['desc', 'sub aux del']);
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
    'desc', 'sub aux del', 'desc', 'sub aux del', 'data'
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
