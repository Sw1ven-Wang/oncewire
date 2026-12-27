import { IDBFactory } from 'fake-indexeddb';
import { Tinode } from 'tinode-sdk';
import Outbox, { clientId, definiteFailure, throttleReason } from './outbox.js';

const id = 'client-message-id';
const msg = {content: 'hello', head: {reply: '3'}};
const boxes = [];
function setup(uid = 'usrMe', server = 'http://local') {
  const client = new Tinode({transport: 'ws', memoryOnly: true});
  client._myUID = uid;
  client._authenticated = true;
  const topic = client.getTopic('grpTest');
  topic._attached = true;
  client.publishMessage = jest.fn().mockRejectedValue({code: 500});
  const box = new Outbox(client, server, jest.fn());
  boxes.push(box);
  return {client, topic, box};
}
const first = box => [...box.entries.values()][0];

beforeEach(() => {
  global.indexedDB = new IDBFactory();
  jest.useFakeTimers({doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask']});
});
afterEach(() => {
  boxes.splice(0).forEach(box => box.close());
  jest.useRealTimers();
  delete global.indexedDB;
  delete navigator.locks;
});

test.each([
  [{code: 400}, true], [{code: 403}, true], [{code: 409, params: {what: 'cmid'}}, true],
  [{code: 409, text: 'must attach first'}, false], [{code: 429}, false], [{code: 504}, false],
  [{code: 418, transport: true}, false], [new Error('disconnected'), false]
])('classifies %j', (err, expected) => expect(definiteFailure(err)).toBe(expected));

test('non-secure context uses 128 random bits', () => {
  expect(clientId({getRandomValues: bytes => bytes.fill(7)})).toBe('07'.repeat(16));
});

test('failed local commit makes no publish or bubble', async () => {
  const {box, topic, client} = setup();
  global.indexedDB = undefined;
  await expect(box.enqueue(topic, msg, id)).rejects.toThrow();
  expect(client.publishMessage).not.toHaveBeenCalled();
  expect(topic.getClientMessage(id)).toBeUndefined();
});

test('one flight for 20 manual retries and restore, immutable payload', async () => {
  const {box, topic, client} = setup();
  const pub = structuredClone(msg);
  await box.enqueue(topic, pub, id);
  const entry = first(box);
  await entry.flight;
  pub.head.reply = 'changed';
  entry.draft.content = 'edited';
  await Promise.all([box.restore(), ...Array.from({length: 20}, () => entry.draft._retry())]);
  expect(client.publishMessage).toHaveBeenCalledTimes(2);
  expect(client.publishMessage.mock.calls[1][0]).toMatchObject({
    content: 'hello', head: {reply: '3', 'x-im-cmid': id}
  });
  expect(client.publishMessage.mock.calls[1][2]).toBe(8000);
});

test('three automatic retries persist across reload, then only manual retry', async () => {
  const {box, client, topic} = setup();
  await box.enqueue(topic, msg, id);
  const entry = first(box);
  await entry.flight;
  for (let i = 0; i < 4; i++) {
    await jest.advanceTimersByTimeAsync(6000);
    await entry.flight;
  }
  expect(client.publishMessage).toHaveBeenCalledTimes(4);
  box.close();
  const next = setup();
  await next.box.restore();
  await jest.advanceTimersByTimeAsync(30000);
  expect(next.client.publishMessage).not.toHaveBeenCalled();
  next.client.publishMessage.mockResolvedValue({code: 202, params: {seq: 9, dup: true}});
  await first(next.box).draft._retry();
  expect(next.topic.getClientMessage(id).seq).toBe(9);
  expect(next.box.entries.size).toBe(0);
});

test('definite errors survive logout, isolated by server, user and topic', async () => {
  const {box, client, topic} = setup();
  client.publishMessage.mockRejectedValue({code: 403});
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  const other = client.getTopic('grpOther');
  other._attached = true;
  await box.enqueue(other, msg, id);
  await Promise.all([...box.entries.values()].map(entry => entry.flight));
  expect(box.entries.size).toBe(2);
  box.close();
  for (const next of [setup('usrSomeone'), setup('usrMe', 'http://elsewhere')]) {
    await next.box.restore();
    expect(next.box.entries.size).toBe(0);
  }
  const next = setup();
  await next.box.restore();
  await jest.advanceTimersByTimeAsync(30000);
  expect(next.client.publishMessage).not.toHaveBeenCalled();
  expect(next.topic.getClientMessage(id)._fatal).toBe(true);
  await next.topic.getClientMessage(id)._discard();
  expect(next.topic.getClientMessage(id)).toBeUndefined();
  expect(next.box.entries.size).toBe(1);
});

test.each([true, false])('concurrent tabs claim a record with locks enabled = %s', async enabled => {
  if (!enabled) {
    Object.defineProperty(navigator, 'locks', {configurable: true, value: undefined});
  }
  const {box, topic, client} = setup();
  let resolve;
  client.publishMessage.mockReturnValue(new Promise(done => { resolve = done; }));
  await box.enqueue(topic, msg, id);
  const second = setup();
  await second.box.restore();
  await first(second.box).draft._retry();
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
  expect(second.client.publishMessage).not.toHaveBeenCalled();
  resolve({code: 202, params: {seq: 9}});
  await first(box).flight;
});

test('a data echo wins over a lost acknowledgement', async () => {
  const {client, box, topic} = setup();
  client.publishMessage.mockImplementation(async pub => {
    const echo = {...pub, seq: 5};
    topic._routeData(echo);
    box.confirm(echo);
    throw new Error('timeout');
  });
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  await jest.advanceTimersByTimeAsync(20000);
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
  expect(topic.getClientMessage(id).seq).toBe(5);
  expect(box.entries.size).toBe(0);
});

test('an aborted add cannot send, even when the topic is connected', async () => {
  const {box, topic, client} = setup();
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  await expect(box.enqueue(topic, {content: 'different'}, id)).rejects.toMatchObject({name: 'ConstraintError'});
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
  expect(topic.getClientMessage(id).content).toBe('hello');
});

test('same text sent intentionally twice yields distinct IDs and server sequences', async () => {
  const {box, topic, client} = setup();
  let seq = 0;
  client.publishMessage.mockImplementation(async () => ({code: 202, params: {seq: ++seq}}));
  await Promise.all([box.enqueue(topic, msg), box.enqueue(topic, msg)]);
  // One after another.
  while (box.entries.size) await Promise.all([...box.entries.values()].map(entry => entry.flight || entry.removed));
  const ids = [];
  topic.messages(pub => ids.push(pub.head['x-im-cmid']));
  expect(new Set(ids).size).toBe(2);
  expect(client.publishMessage).toHaveBeenCalledTimes(2);
});

test('offline draft is restored on reconnect and not sent by a closed session', async () => {
  const {box, client, topic} = setup();
  client._authenticated = false;
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  expect(topic.getClientMessage(id)._failed).toBe(true);
  client._authenticated = true;
  await box.restore();
  box.close();
  await jest.advanceTimersByTimeAsync(2000);
  expect(client.publishMessage).not.toHaveBeenCalled();
  const next = setup();
  await next.box.restore();
  await jest.advanceTimersByTimeAsync(2000);
  await first(next.box).flight;
  expect(next.client.publishMessage.mock.calls[0][0].head['x-im-cmid']).toBe(id);
});

test.each([{code: 202}, {code: 202, params: {dup: true}}, {code: 202, params: {seq: 0}}])(
  'invalid acceptance %j retains an unconfirmed, retryable draft', async ctrl => {
    const {box, client, topic} = setup();
    client.publishMessage.mockResolvedValue(ctrl);
    await box.enqueue(topic, msg, id);
    await first(box).flight;
    const pub = topic.getClientMessage(id);
    expect(topic.msgStatus(pub)).toBe(Tinode.MESSAGE_STATUS_FAILED);
    expect(first(box).timer).toBeTruthy();
  });

test.each([[404, false], [422, true]])('%i is terminal and preserves attachment guidance on reload',
  async (code, reupload) => {
    const {box, topic, client} = setup();
    client.publishMessage.mockRejectedValue({code, params: reupload ? {what: 'attachment'} : {}});
    await box.enqueue(topic, msg, id);
    await first(box).flight;
    box.close();
    const next = setup();
    await next.box.restore();
    const pub = next.topic.getClientMessage(id);
    expect(next.topic.msgStatus(pub)).toBe(Tinode.MESSAGE_STATUS_FATAL);
    expect(pub._reupload).toBe(reupload);
    expect(first(next.box).timer).toBeFalsy();
  });

test('term reattaches only me, the open topic and pending topics with backoff', async () => {
  const {box, client, topic} = setup();
  const opened = client.getTopic('grpOpen');
  box.selectedTopic = () => opened.name;
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  client.subscribe = jest.fn().mockRejectedValueOnce({code: 503})
    .mockImplementation(name => Promise.resolve({code: 200, topic: name}));
  for (const name of [topic.name, opened.name, 'grpIdle', 'me']) {
    client.getTopic(name)._resetSub();
    box.onTerm(name);
    box.onTerm(name);
  }
  expect(client.subscribe).not.toHaveBeenCalled();
  await jest.advanceTimersByTimeAsync(4000);
  expect(client.subscribe.mock.calls.map(c => c[0]).sort()).toEqual(
    [topic.name, opened.name, 'me', client.subscribe.mock.calls[0][0]].sort());
  expect(client.subscribe.mock.calls.find(c => c[0] === opened.name)[1]).toBeUndefined();
  expect(client.getMeTopic().isSubscribed()).toBe(true);
  expect(topic.isSubscribed()).toBe(true);
  expect(opened.isSubscribed()).toBe(true);
  await first(box).flight;
});

test.each(['reconnect', 'term'])('%s gives exhausted pending messages just one new retry round', async event => {
  const {box, client, topic} = setup();
  box.retries = 1;
  await box.enqueue(topic, msg, id);
  const entry = first(box);
  await entry.flight;
  await jest.advanceTimersToNextTimerAsync();
  await entry.flight;
  expect(client.publishMessage).toHaveBeenCalledTimes(2);
  if (event === 'term') {
    topic._resetSub();
    client.subscribe = jest.fn().mockResolvedValue({code: 200, topic: topic.name});
    box.onTerm(topic.name);
    const task = box.recoveries.get(topic.name);
    await jest.advanceTimersToNextTimerAsync();
    await task.flight;
  } else {
    await box.restore(true);
  }
  for (let i = 0; i < 4; i++) {
    await jest.advanceTimersToNextTimerAsync();
    await entry.flight;
  }
  expect(client.publishMessage).toHaveBeenCalledTimes(4);
  expect(entry.timer).toBeFalsy();
  expect(entry.row.id).toBe(id);
});

test('term delegates history recovery and stops retrying when the topic is closed', async () => {
  const {box, client, topic} = setup();
  box.selectedTopic = () => topic.name;
  topic._routeData({seq: 3, content: 'before', from: 'usrOther', ts: new Date()});
  topic._resetSub();
  client.subscribe = jest.fn().mockRejectedValue({code: 503});
  box.onTerm(topic.name);
  topic._routeData({seq: 6, content: 'late', from: 'usrOther', ts: new Date()});
  await jest.advanceTimersByTimeAsync(400);
  expect(client.subscribe.mock.calls[0][1]).toBeUndefined();
  box.selectedTopic = () => null;
  await jest.advanceTimersByTimeAsync(30000);
  expect(client.subscribe).toHaveBeenCalledTimes(1);
  expect(box.recoveries.size).toBe(0);
});

test('reattachment retries are bounded and logout cancels delayed attempts', async () => {
  const {client, box} = setup();
  client.subscribe = jest.fn().mockRejectedValue({code: 503});
  box.onTerm('me');
  await jest.advanceTimersByTimeAsync(60000);
  expect(client.subscribe).toHaveBeenCalledTimes(7);
  box.onTerm('me');
  box.close();
  await jest.advanceTimersByTimeAsync(60000);
  expect(client.subscribe).toHaveBeenCalledTimes(7);
});

test('revocation stops pending retries and persists a copyable failure', async () => {
  const {box, topic, client} = setup();
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  const retry = first(box).draft._retry;
  topic.clearHistory();
  await box.revoke(topic.name);
  await retry();
  await jest.advanceTimersByTimeAsync(20000);
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
  expect(topic.getClientMessage(id)).toMatchObject({_fatal: true, content: 'hello'});
  box.close();
  const next = setup();
  await next.box.restore();
  expect(first(next.box).draft._retry).toBeUndefined();
  expect(first(next.box).draft._fatal).toBe(true);
});

test.each([403, 404])('N6 rejected first subscription on recovery remains retryable (%i)', async code => {
  const {box, topic, client} = setup();
  await box.enqueue(topic, msg, id);
  const entry = first(box);
  await entry.flight;
  topic._previewPeer = true;
  topic._resetSub();
  box.sync = {interrupted: jest.fn(), unavailable: jest.fn(), close: jest.fn()};
  client.subscribe = jest.fn().mockRejectedValue({code});
  box.onTerm(topic.name);
  const task = box.recoveries.get(topic.name);
  await jest.advanceTimersToNextTimerAsync();
  await task.flight;
  expect(box.sync.unavailable).not.toHaveBeenCalled();
  expect(entry.row.failed).toBe(true);
  expect(entry.draft._fatal).toBe(true);
  expect(entry.draft._revoked).toBeFalsy();
});

test('N3 term cannot subscribe a contact preview with no pending message', () => {
  const {box, topic} = setup();
  box.selectedTopic = () => topic.name;
  topic._previewPeer = true;
  topic._resetSub();
  box.onTerm(topic.name);
  expect(box.recoveries.size).toBe(0);
});

const busy = (code, what, wait) => ({code, params: {what, retry_after: wait}});
const contents = client => client.publishMessage.mock.calls.map(call => call[0].content);
async function advance(box, ms) {
  for (let i = 0; i < ms; i += 100) {
    await jest.advanceTimersByTimeAsync(100);
    await Promise.all([...box.entries.values()].map(e => e.flight));
  }
}

test('messages refused by the rate limit are sent later in order with the same ID', async () => {
  const {box, client, topic} = setup();
  let allowed = 0, seq = 0;
  client.publishMessage = jest.fn(async pub => {
    if (!allowed) throw busy(429, 'rate', 2000);
    allowed--;
    return {code: 202, params: {seq: ++seq}};
  });
  await box.enqueue(topic, {content: 'first'}, 'id-1');
  await first(box).flight;
  jest.advanceTimersByTime(1);
  await box.enqueue(topic, {content: 'second'}, 'id-2');
  jest.advanceTimersByTime(1);
  await box.enqueue(topic, {content: 'third'}, 'id-3');
  expect(contents(client)).toEqual(['first']);
  for (const entry of box.entries.values()) {
    expect(entry.draft).toMatchObject({_throttled: 'rate', _failed: false});
    expect(topic.msgStatus(entry.draft)).not.toBe(Tinode.MESSAGE_STATUS_FAILED);
  }
  await advance(box, 1900);
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
  // Many more refusals than the usual retry limit.
  await advance(box, 12000);
  expect(new Set(contents(client))).toEqual(new Set(['first']));
  expect(client.publishMessage.mock.calls.length).toBeGreaterThan(5);
  client.publishMessage.mockClear();
  allowed = 2;
  await advance(box, 2200);
  expect(contents(client)).toEqual(['first', 'second', 'third']);
  expect(client.publishMessage.mock.calls.map(c => c[0].head['x-im-cmid'])).toEqual(['id-1', 'id-2', 'id-3']);
  allowed = 1;
  await advance(box, 2200);
  expect(box.entries.size).toBe(0);
  expect(topic.getClientMessage('id-3').seq).toBe(3);
});

test('an overload is waited out for a limited time, then a manual retry works', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue(busy(503, 'overload', 5000));
  await box.enqueue(topic, msg, id);
  const entry = first(box);
  await advance(box, 119000);
  expect(entry.draft).toMatchObject({_throttled: 'overload', _failed: false});
  await advance(box, 10000);
  expect(entry.draft._failed).toBe(true);
  expect(entry.draft._throttled).toBeUndefined();
  const calls = client.publishMessage.mock.calls.length;
  await advance(box, 30000);
  expect(client.publishMessage).toHaveBeenCalledTimes(calls);
  client.publishMessage.mockResolvedValue({code: 202, params: {seq: 4}});
  await entry.draft._retry();
  expect(topic.getClientMessage(id).seq).toBe(4);
});

test('a limiter outage holds later drafts behind the same ID, transport errors do not', async () => {
  const {box, client, topic} = setup();
  const refused = busy(503, 'rate_unavailable', 1800);
  expect(throttleReason({...refused, transport: true})).toBeNull();
  client.publishMessage.mockRejectedValue(refused);
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  expect(first(box).draft._throttled).toBe('rate_unavailable');
  await box.enqueue(topic, {content: 'later'}, 'next');
  await advance(box, 1700);
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
  await advance(box, 30000);
  expect(client.publishMessage.mock.calls.length).toBeGreaterThan(4);
  expect(client.publishMessage.mock.calls.every(([pub]) => pub.head['x-im-cmid'] === id)).toBe(true);
  client.publishMessage.mockResolvedValueOnce({code: 202, params: {seq: 1}})
    .mockResolvedValueOnce({code: 202, params: {seq: 2}});
  await advance(box, 2200);
  expect(topic.getClientMessage(id).seq).toBe(1);
  expect(topic.getClientMessage('next').seq).toBe(2);
  expect(box.entries.size).toBe(0);
});

test('an unrecognized 503 reason leaves the draft available after a reload', async () => {
  const {box, client, topic} = setup();
  client.publishMessage.mockRejectedValue(busy(503, 'unknown_service', 1500));
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  await advance(box, 30000);
  expect(client.publishMessage).toHaveBeenCalledTimes(4);
  box.close();
  const next = setup();
  await next.box.restore();
  next.client.publishMessage.mockResolvedValue({code: 202, params: {seq: 2}});
  await first(next.box).draft._retry();
  expect(next.client.publishMessage.mock.calls[0][0].head['x-im-cmid']).toBe(id);
  expect(next.topic.getClientMessage(id).seq).toBe(2);
});

test('a plain 503 is still an unconfirmed attempt', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue({code: 503});
  await box.enqueue(topic, msg, id);
  await first(box).flight;
  expect(first(box).draft).toMatchObject({_failed: true});
  expect(box.throttled.size).toBe(0);
});

test('waiting messages survive a reconnect, a discard and a revoked chat', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue(busy(429, 'rate', 1000));
  await box.enqueue(topic, {content: 'a'}, 'a');
  await first(box).flight;
  jest.advanceTimersByTime(1);
  await box.enqueue(topic, {content: 'b'}, 'b');
  client._authenticated = false;
  await advance(box, 3000);
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
  client._authenticated = true;
  await first(box).draft._discard();
  client.publishMessage.mockResolvedValue({code: 202, params: {seq: 1}});
  await box.resume(topic.name);
  await advance(box, 200);
  expect(contents(client)).toEqual(['a', 'b']);
  expect(box.entries.size).toBe(0);

  client.publishMessage.mockRejectedValue(busy(429, 'rate', 1000));
  await box.enqueue(topic, {content: 'c'}, 'c');
  await first(box).flight;
  await box.revoke(topic.name);
  client.publishMessage.mockClear();
  await advance(box, 3000);
  expect(client.publishMessage).not.toHaveBeenCalled();
  expect(first(box).draft).toMatchObject({_fatal: true, _throttled: undefined});
});

test('waiting ends in time when the chat cannot be joined again', async () => {
  const {box, client, topic} = setup();
  const other = client.getTopic('grpOther');
  other._attached = true;
  client.publishMessage = jest.fn().mockRejectedValue(busy(429, 'rate', 20000));
  await box.enqueue(topic, {content: 'a'}, 'a');
  await first(box).flight;
  jest.advanceTimersByTime(1);
  await box.enqueue(other, {content: 'b'}, 'b');
  topic._attached = false;
  topic.subscribe = jest.fn().mockRejectedValue({code: 503});
  client.publishMessage = jest.fn().mockResolvedValue({code: 202, params: {seq: 1}});
  box.onTerm(topic.name);
  await advance(box, 30000);
  expect(box.recoveries.size).toBe(0);
  expect(contents(client)).toEqual(['b']);
  expect(first(box).draft).toMatchObject({_failed: true, _throttled: undefined});
  topic._attached = true;
  await first(box).draft._retry();
  expect(box.entries.size).toBe(0);
});

test('the time limit does not depend on sending and covers queued messages', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue(busy(503, 'overload', 5000));
  await box.enqueue(topic, {content: 'a'}, 'a');
  await first(box).flight;
  await box.enqueue(topic, {content: 'b'}, 'b');
  client._authenticated = false;
  await advance(box, 119000);
  expect([...box.entries.values()].map(e => e.draft._failed)).toEqual([false, false]);
  await advance(box, 2000);
  expect([...box.entries.values()].map(e => e.draft._failed)).toEqual([true, true]);
  // A reconnect is a new chance.
  client._authenticated = true;
  client.publishMessage = jest.fn().mockResolvedValue({code: 202, params: {seq: 1}});
  await box.resume(topic.name);
  await advance(box, 3000);
  expect(box.entries.size).toBe(0);
});

test('a reload keeps the order and the pause', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue(busy(429, 'rate', 10000));
  for (const name of ['a', 'b', 'c', 'd']) {
    await box.enqueue(topic, {content: name}, name);
    await first(box).flight;
    jest.advanceTimersByTime(1);
  }
  await advance(box, 200);
  box.close();
  const next = setup();
  let seq = 0;
  next.client.publishMessage = jest.fn(async () => ({code: 202, params: {seq: ++seq}}));
  await next.box.restore();
  await advance(next.box, 9000);
  expect(next.client.publishMessage).not.toHaveBeenCalled();
  await advance(next.box, 2000);
  expect(contents(next.client)).toEqual(['a', 'b', 'c', 'd']);
});

test('a new message does not overtake the one being sent after a pause', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue(busy(429, 'rate', 1000));
  await box.enqueue(topic, {content: 'a'}, 'a');
  await first(box).flight;
  let finish;
  client.publishMessage = jest.fn(() => new Promise((resolve, reject) => { finish = {resolve, reject}; }));
  await jest.advanceTimersByTimeAsync(1100);
  for (let i = 0; i < 20 && !finish; i++) await new Promise(setImmediate);
  expect(contents(client)).toEqual(['a']);
  jest.advanceTimersByTime(1);
  await box.enqueue(topic, {content: 'b'}, 'b');
  await jest.advanceTimersByTimeAsync(500);
  expect(contents(client)).toEqual(['a']);
  client.publishMessage.mockResolvedValue({code: 202, params: {seq: 2}});
  finish.reject(busy(429, 'rate', 1000));
  await advance(box, 2500);
  expect(contents(client)).toEqual(['a', 'a', 'b']);
});

test('after a long refusal the messages continue in order upon reconnect or reload', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue(busy(503, 'overload', 5000));
  for (const name of ['a', 'b', 'c', 'd', 'e']) {
    await box.enqueue(topic, {content: name}, name);
    await first(box).flight;
    jest.advanceTimersByTime(1);
  }
  client._authenticated = false;
  await advance(box, 125000);
  expect([...box.entries.values()].every(e => e.draft._failed)).toBe(true);
  let seq = 0;
  client.publishMessage = jest.fn(async () => ({code: 202, params: {seq: ++seq}}));
  client._authenticated = true;
  await box.resume(topic.name);
  await advance(box, 2000);
  expect(contents(client)).toEqual(['a', 'b', 'c', 'd', 'e']);
  expect(box.entries.size).toBe(0);
});

// Let everything which is due happen.
const settle = async (box, ms) => {
  for (let at = 0; at < ms; at += 50) {
    await jest.advanceTimersByTimeAsync(50);
    await Promise.all([...box.entries.values()].map(e => e.flight));
    await new Promise(resolve => setImmediate(resolve));
  }
};
const sent = client => client.publishMessage.mock.calls.map(c => c[0].content).join('');

test('messages written offline keep their order, also with one written after the reconnect', async () => {
  for (let round = 0; round < 8; round++) {
    global.indexedDB = new IDBFactory();
    const {box, topic, client} = setup();
    let seq = 0;
    client.publishMessage = jest.fn(async () => ({code: 202, params: {seq: ++seq}}));
    topic.subscribe = jest.fn(async () => { topic._attached = true; return {code: 200}; });
    client._authenticated = topic._attached = false;
    for (const name of '12345') await box.enqueue(topic, {content: name}, 'client-id-' + name + '-000000');
    expect([...box.entries.values()].every(e => e.draft._failed)).toBe(true);
    client._authenticated = true;
    await box.restore(true);
    await jest.advanceTimersByTimeAsync(100);
    await box.enqueue(topic, {content: '6'}, 'client-id-6-000000');
    await settle(box, 5000);
    expect(sent(client)).toBe('123456');
    box.close();
  }
});

test('a later message waits for the retries of an earlier one, not for a refused one', async () => {
  const {box, topic, client} = setup();
  let seq = 0, broken = 2;
  client.publishMessage = jest.fn(async pub => {
    if (pub.content === '1' && broken-- > 0) throw {code: 500};
    if (pub.content === '3') throw {code: 400};
    return {code: 202, params: {seq: ++seq}};
  });
  for (const name of '1234') await box.enqueue(topic, {content: name}, 'client-id-' + name + '-000000');
  await settle(box, 6000);
  expect(sent(client)).toBe('111234');
  expect([...box.entries.values()].map(e => [e.row.failed, e.draft.content])).toEqual([[true, '3']]);
});

test('a message which cannot be sent at all does not block the chat for ever', async () => {
  const {box, topic, client} = setup();
  let seq = 0;
  client.publishMessage = jest.fn(async pub => {
    if (pub.content === '1') throw {code: 500};
    return {code: 202, params: {seq: ++seq}};
  });
  for (const name of '12') await box.enqueue(topic, {content: name}, 'client-id-' + name + '-000000');
  await settle(box, 12000);
  expect(sent(client)).toBe('11112');
  expect(first(box).draft._failed).toBe(true);
});

test('messages wait while the user has turned reading off', async () => {
  const {box, topic, client} = setup();
  let seq = 0;
  box.sync = {revoke: jest.fn(), request: jest.fn(), rejoined: jest.fn(), close: jest.fn()};
  client.publishMessage = jest.fn(async () => {
    // The access has changed while the message was on its way.
    if (!seq++) { topic._readDisabled = true; throw {code: 403}; }
    return {code: 202, params: {seq}};
  });
  for (const name of '12') await box.enqueue(topic, {content: name}, 'client-id-' + name + '-000000');
  await settle(box, 5000);
  expect(sent(client)).toBe('1');
  expect(box.sync.revoke).not.toHaveBeenCalled();
  expect([...box.entries.values()].map(e => [e.draft._failed, !!e.row.failed])).toEqual([[true, false], [true, false]]);
  topic._readDisabled = false;
  await box.resume(topic.name);
  await settle(box, 3000);
  expect(sent(client)).toBe('112');
});

const overload = {code: 503, params: {what: 'overload', retry_after: 300}};
const accept = client => { let seq = 0; return async () => ({code: 202, params: {seq: ++seq}}); };

test('order is kept when a throttled message fails for another reason', async () => {
  const {box, topic, client} = setup();
  const saved = [];
  let calls = 0;
  client.publishMessage = jest.fn(async pub => {
    calls++;
    if (calls <= 1) throw overload;
    if (calls === 2) throw {code: 500};
    saved.push(pub.content);
    return {code: 202, params: {seq: saved.length}};
  });
  for (const name of 'ABC') await box.enqueue(topic, {content: name}, 'client-id-' + name + '-000000');
  await settle(box, 8000);
  expect(saved.join('')).toBe('ABC');
});

test('order is kept when another chat is throttled', async () => {
  const {box, topic, client} = setup();
  const other = client.getTopic('grpOther');
  other._attached = true;
  const saved = [];
  let a = 0, x = 0;
  client.publishMessage = jest.fn(async pub => {
    if (pub.content === 'A' && !a++) throw {code: 500};
    if (pub.content === 'X' && !x++) throw overload;
    if (pub.content !== 'X') saved.push(pub.content);
    return {code: 202, params: {seq: saved.length + 1}};
  });
  await box.enqueue(topic, {content: 'A'}, 'client-id-A-000000');
  await box.enqueue(other, {content: 'X'}, 'client-id-X-000000');
  await Promise.all([...box.entries.values()].map(e => e.flight));
  await box.enqueue(topic, {content: 'B'}, 'client-id-B-000000');
  await settle(box, 8000);
  expect(saved.join('')).toBe('AB');
  expect(box.entries.size).toBe(0);
});

test('a message waiting behind one refused for too long is not forgotten', async () => {
  const {box, topic, client} = setup();
  let busy = true;
  const ok = accept(client);
  let release;
  client.publishMessage = jest.fn(async pub => {
    if (pub.content === 'A' && !release) await new Promise(resolve => { release = resolve; });
    if (busy) throw overload;
    return ok(pub);
  });
  await box.enqueue(topic, {content: 'A'}, 'client-id-A-000000');
  while (!release) await new Promise(resolve => setImmediate(resolve));
  await box.enqueue(topic, {content: 'B'}, 'client-id-B-000000');
  release();
  await settle(box, 125000);
  busy = false;
  await settle(box, 130000);
  const left = [...box.entries.values()];
  // Either sent, or shown as failed with a retry.
  expect(left.every(e => e.draft._failed)).toBe(true);
  expect(left.map(e => e.draft.content)).not.toContain('B');
}, 30000);

test('a manual retry refused by a busy server is sent when the server recovers', async () => {
  const {box, client, topic} = setup();
  client.publishMessage = jest.fn().mockRejectedValue(busy(503, 'overload', 1000));
  await box.enqueue(topic, msg, id);
  const entry = first(box);
  await advance(box, 130000);
  expect(entry.draft._failed).toBe(true);
  await entry.draft._retry();
  expect(entry.draft).toMatchObject({_throttled: 'overload', _failed: false});
  client.publishMessage.mockResolvedValue({code: 202, params: {seq: 4}});
  await advance(box, 5000);
  expect(box.entries.size).toBe(0);
});

test.each([false, true])('manual retry queues behind an earlier draft and skips a refusal (%s)', async refuse => {
  const {box, topic, client} = setup();
  client._authenticated = false;
  for (const text of 'AB') await box.enqueue(topic, {content: text}, 'offline-draft-id-' + text);
  client._authenticated = true;
  let seq = 0;
  client.publishMessage = jest.fn(async pub => {
    if (refuse && pub.content === 'A') throw {code: 400};
    return {code: 202, params: {seq: ++seq}};
  });
  await box.restore(true);
  const [a, b] = [...box.entries.values()];
  expect(a.timer).toBeTruthy();
  await b.draft._retry();
  expect(sent(client)).toBe('');
  expect(b.draft._throttled).toBe('queued');
  await settle(box, 3000);
  expect(sent(client)).toBe('AB');
  if (refuse) {
    expect(a.draft._fatal).toBe(true);
    await a.draft._discard();
    expect(box.entries.size).toBe(0);
  }
});

async function queuedRetry(kind) {
  const {box, client} = setup();
  const topic = client.getTopic(kind === 'detached' ? 'usrPeer' : 'grpTest');
  topic._attached = true;
  if (kind === 'detached') topic.instance = 'current';
  if (kind === 'exhausted') box.retries = 0;
  client.publishMessage.mockRejectedValue({code: kind === 'exhausted' ? 500 : 400});
  await box.enqueue(topic, {content: 'A'}, id, kind === 'detached' ? 'old' : undefined);
  const a = first(box);
  await a.flight;
  if (kind === 'exhausted') expect(a.row.attempts).toBeGreaterThan(box.retries);
  else expect(a.row.failed).toBe(true);
  client._authenticated = false;
  for (const text of 'BC') await box.enqueue(topic, {content: text}, id + text);
  const [, b, c] = box.entries.values();
  b.row.created = a.row.created - 1;
  box.confirmResend = jest.fn(() => true);
  await a.draft._retry();
  expect(a.draft._throttled).toBe('queued');
  let seq = 0;
  client.publishMessage = jest.fn(async () => ({code: 202, params: {seq: ++seq}}));
  return {box, client, topic, a, b, c};
}

test.each(['refused', 'detached', 'exhausted'])('queued %s retry resumes with reconnect jitter', async kind => {
  const {box, client, topic, b} = await queuedRetry(kind);
  await b.draft._discard();
  client._authenticated = true;
  await box.resume(topic.name);
  await settle(box, 500);
  expect(sent(client)).toBe('');
  await settle(box, 4500);
  expect(sent(client)).toBe('AC');
  if (kind === 'detached') expect(box.confirmResend).toHaveBeenCalledTimes(1);
});

test.each(['refused', 'detached'])('restore resumes a lone queued %s retry without another click', async kind => {
  const {box, client, topic, b, c} = await queuedRetry(kind);
  await b.draft._discard();
  await c.draft._discard();
  client._authenticated = true;
  topic._attached = false;
  client.subscribe = jest.fn().mockResolvedValue({code: 200, topic: topic.name, params: {instance: topic.instance}});
  await box.restore(true);
  await settle(box, 5000);
  expect(sent(client)).toBe('A');
});

test('a queued resend confirmation cannot follow another change of private chat', async () => {
  const {box, client, topic, a, b, c} = await queuedRetry('detached');
  await c.draft._discard();
  topic._acceptInstance('replacement');
  topic._attached = true;
  client._authenticated = true;
  await b.draft._discard();
  await settle(box, 2000);
  expect(sent(client)).toBe('');
  expect(a.draft._failed).toBe(true);
});

test.each(['refused', 'detached', 'exhausted'])('busy Web Lock returns queued %s retry to the user', async kind => {
  const {box, client, a, b} = await queuedRetry(kind);
  const request = jest.fn(async (key, options, run) => run(request.mock.calls.length === 1 ? null : {}));
  Object.defineProperty(navigator, 'locks', {configurable: true, value: {request}});
  client._authenticated = true;
  await b.draft._discard();
  await settle(box, 5000);
  expect(sent(client)).toBe('C');
  expect(a.draft).toMatchObject({_failed: true, _throttled: undefined});
  await a.draft._retry();
  expect(sent(client)).toBe('CA');
});

test('giving up on a queued manual retry leaves it to the user', async () => {
  const {box, client, a, b} = await queuedRetry('refused');
  box.hold(a);
  await box.giveUp(a);
  client._authenticated = true;
  await b.draft._discard();
  await settle(box, 3000);
  expect(sent(client)).toBe('C');
  expect(a.draft._failed).toBe(true);
});

test.each(['refused', 'detached'])('a failed rejoin returns a queued %s retry to the user', async kind => {
  const {box, client, topic, a, b, c} = await queuedRetry(kind);
  if (kind === 'detached') {
    await b.draft._discard();
    await c.draft._discard();
  }
  client._authenticated = true;
  topic._attached = false;
  topic.subscribe = jest.fn().mockRejectedValue(kind === 'detached' ?
    {code: 409, params: {what: 'instance'}} : {code: 403});
  box.onTerm(topic.name);
  await settle(box, 2000);
  expect(sent(client)).toBe('');
  if (kind === 'refused') expect(a.stuck).toBe(true);
  expect(a.manual).toBeFalsy();
  expect(a.draft).toMatchObject({_failed: true, _throttled: undefined});
});
