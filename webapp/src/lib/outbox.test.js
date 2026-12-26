import { IDBFactory } from 'fake-indexeddb';
import { Tinode } from 'tinode-sdk';
import Outbox, { clientId, definiteFailure } from './outbox.js';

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
  await Promise.all([...box.entries.values()].map(entry => entry.flight));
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
