import { IDBFactory } from 'fake-indexeddb';
import { Tinode } from 'tinode-sdk';
import Outbox from './outbox.js';
import HistorySync from './history-sync.js';

const id = 'retry-after-gone-0000';
let client, topic, box, sync;
const first = () => [...box.entries.values()][0];
function init(name = 'usrPeer') {
  client = new Tinode({transport: 'ws', memoryOnly: true});
  client._myUID = 'usrMe';
  client._authenticated = true;
  client.note = jest.fn();
  topic = client.getTopic(name);
  client.subscribe = jest.fn().mockResolvedValue({code: 200, topic: name, params: {instance: 'new'}});
  client.publishMessage = jest.fn().mockResolvedValue({code: 202, params: {seq: 1}});
  box = new Outbox(client, 'http://local', jest.fn());
  sync = box.sync = new HistorySync(client, box, () => {});
}
beforeEach(() => {
  global.indexedDB = new IDBFactory();
  jest.useFakeTimers({doNotFake: ['setImmediate', 'nextTick', 'queueMicrotask']});
  init();
});
afterEach(() => {
  box.close();
  jest.useRealTimers();
  delete global.indexedDB;
});
const contact = (instance, read) => client.getMeTopic()._processMetaSubs([
  {topic: topic.name, instance, seq: 1, read, recv: read}]);
const data = (instance, content, seq = 1) => topic._routeData({
  topic: topic.name, instance, seq, ts: new Date(), from: 'usrPeer', content});
test('a retained page accepts reused sequence numbers and rejects stale history and counts', () => {
  contact('old', 1);
  data('old', 'old');
  const win = sync.window(topic);
  win.start = win.syncedTo = topic._delSynced = 1;
  topic._resetSub();
  contact('new', 0);
  data('new', 'new');
  topic._routeMeta({desc: {instance: 'old', seq: 9, read: 9, unread: 0}});
  data('old', 'late', 2);
  contact('old', 8);
  expect(topic.findMessage(1).content).toBe('new');
  expect(topic.findMessage(2)).toBeUndefined();
  expect(topic.read).toBe(0);
  expect(topic._delSynced).toBe(0);
  expect(sync.window(topic)).not.toBe(win);
});

test('lost ack followed by deletion on another device must not reopen or publish into a new chat', async () => {
  contact('old', 0);
  topic._attached = true;
  client.publishMessage.mockRejectedValue(new Error('lost'));
  await box.enqueue(topic, {content: 'unsure'}, id);
  const entry = first();
  await entry.flight;
  box.close();
  init();
  client.getMeTopic()._processMetaSubs([]);
  await box.restore();
  await jest.advanceTimersByTimeAsync(3000);
  await first()?.flight;
  expect(client.publishMessage).not.toHaveBeenCalled();
  expect(entry.row.published).toBe(true);
  expect(entry.row.instance).toBe('old');
  expect(first().row.failed).toBe(true);
  expect(first().draft.content).toBe('unsure');
  await first().draft._retry();
  expect(client.publishMessage.mock.calls[0][0].head).toMatchObject({'x-im-instance': 'new', 'x-im-cmid': id});
});
test('a late publish acknowledgement cannot replace a message in the new instance', async () => {
  contact('old', 0);
  topic._attached = true;
  let finish;
  const sent = new Promise(resolve => {
    client.publishMessage.mockImplementation(() => new Promise(done => {
      finish = done;
      resolve();
    }));
  });
  await box.enqueue(topic, {content: 'keep'}, id);
  const entry = first();
  await sent;
  contact('new', 0);
  data('new', 'current');
  finish({code: 202, params: {seq: 1}});
  await entry.flight;
  expect(topic.findMessage(1).content).toBe('current');
  expect(entry.row.detached).toBe(true);
  expect(entry.draft.content).toBe('keep');
});

test('an upload completed after recreation is retained without sending to the replacement', async () => {
  contact('new', 0);
  topic._attached = true;
  await box.enqueue(topic, {content: {txt: 'attachment'}}, id, 'old');
  await jest.advanceTimersByTimeAsync(3000);
  expect(first().row.detached).toBe(true);
  expect(client.publishMessage).not.toHaveBeenCalled();
});

test('discard after a claimed send removes the pending notice and the stored record', async () => {
  const notices = [];
  box.onPending = entries => notices.push(entries.length);
  contact('old', 0);
  topic._attached = true;
  client.publishMessage.mockRejectedValue({code: 409, params: {what: 'instance'}});
  await box.enqueue(topic, {content: 'keep'}, id);
  const entry = first();
  await entry.flight;
  await entry.draft._discard();
  expect(notices.at(-1)).toBe(0);
  await box.restore();
  expect(box.entries.size).toBe(0);
});

test('offline first contact can subscribe again after a timeout, then retry only the original instance', async () => {
  client._authenticated = false;
  topic._previewPeer = true;
  await box.enqueue(topic, {content: 'first'}, id);
  const entry = first();
  client.subscribe.mockRejectedValueOnce({code: 503});
  client.publishMessage.mockRejectedValueOnce(new Error('lost'));
  client._authenticated = true;
  await box.resume(topic.name);
  for (let i = 0; i < 3; i++) {
    await jest.advanceTimersByTimeAsync(8000);
    await entry.flight;
  }
  expect(client.subscribe).toHaveBeenCalledTimes(2);
  expect(client.publishMessage).toHaveBeenCalledTimes(2);
  for (const [msg] of client.publishMessage.mock.calls) {
    expect(msg.head).toMatchObject({'x-im-instance': 'new', 'x-im-cmid': id});
  }
});
test.each(['grpKeep', 'usrPeer'])('pre-upgrade outbox restores %s safely', async name => {
  const row = {uid: 'usrMe', server: 'http://local', topic: name, created: Date.now(), id,
    attempts: 1, payload: JSON.stringify({content: 'old', head: {'x-im-cmid': id}})};
  await box.restore();
  await new Promise(resolve => {
    const req = indexedDB.open('tinode-web-outbox', 1);
    req.onsuccess = () => {
      const tx = req.result.transaction('pending', 'readwrite');
      tx.objectStore('pending').add(row);
      tx.oncomplete = resolve;
      req.result.close();
    };
  });
  client.getTopic(name)._attached = true;
  await box.restore();
  await jest.advanceTimersByTimeAsync(3000);
  await first()?.flight;
  expect(client.publishMessage).toHaveBeenCalledTimes(name === 'grpKeep' ? 1 : 0);
});

test('bind a first upload when the contact is first learned from the list', () => {
  client.onChatBound = jest.fn();
  contact('first', 0);
  expect(client.onChatBound).toHaveBeenCalledWith(topic);
});

test.each([
  [{replace: ':1'}, {}],
  [{reply: '1', forwarded: 'usrPeer:1'}, {}],
  [{reply: '1', forwarded: 'grpOther:2'}, {forwarded: 'grpOther:2'}]
])('confirmed rebind removes only old chat references %j before publish and reload', async (head, keep) => {
  contact('new', 0);
  topic._attached = true;
  const content = {txt: 'body'};
  await box.enqueue(topic, {content, head: {mime: 'text/x-drafty', ...head}}, id, 'old');
  const entry = first();
  client.publishMessage.mockRejectedValueOnce(new Error('lost reply'));
  await entry.draft._retry();
  const expected = {...keep, mime: 'text/x-drafty', 'x-im-cmid': id};
  const wire = {...expected, 'x-im-instance': 'new'};
  expect(client.publishMessage.mock.calls[0][0].head).toEqual(wire);
  expect(entry.draft.head).toEqual(expected);
  box.close();
  init();
  contact('new', 0);
  topic._attached = true;
  await box.restore();
  expect(JSON.parse(first().row.payload)).toEqual({content, head: expected});
  await jest.advanceTimersByTimeAsync(5000);
  await first()?.flight;
  expect(client.publishMessage.mock.calls[0][0].head).toEqual(wire);
});

test('resending within the original chat keeps the original digest after a lost reply', async () => {
  contact('old', 0);
  topic._attached = true;
  client.publishMessage.mockRejectedValueOnce(new Error('lost'));
  await box.enqueue(topic, {content: 'edit', head: {replace: ':1'}}, id);
  const entry = first();
  await entry.flight;
  sync.left(topic);
  client.subscribe.mockResolvedValue({code: 200, topic: topic.name, params: {instance: 'old'}});
  await entry.draft._retry();
  expect(client.publishMessage.mock.calls[1][0].head).toEqual({'x-im-cmid': id, 'x-im-instance': 'old', replace: ':1'});
});

test('a stale topic joining does not detach a draft already on the new instance', async () => {
  contact('old', 0);
  client._authenticated = false;
  await box.enqueue(topic, {content: 'A'}, id);
  sync.left(topic);
  const live = client.getTopic(topic.name);
  live._acceptInstance('new');
  live._attached = true;
  client._authenticated = true;
  let finish;
  const joining = new Promise(resolve => client.subscribe.mockImplementation(() =>
    new Promise(done => { finish = done; resolve(); })));
  const a = first().draft._retry();
  await joining;
  await box.enqueue(live, {content: 'B'}, id + 'b');
  finish({code: 304, topic: topic.name, params: {instance: 'new'}});
  await a;
  await first()?.flight;
  expect(client.publishMessage.mock.calls.map(([msg]) => msg.content)).toEqual(['A', 'B']);
});

test.each(['left', 'reloaded'])('two confirmed resends share the first join after the chat was %s', async state => {
  contact('old', 0);
  client._authenticated = false;
  for (const content of 'AB') await box.enqueue(topic, {content}, id + content);
  sync.left(topic);
  if (state === 'reloaded') {
    box.close();
    init();
    await box.restore();
  }
  client._authenticated = true;
  let seq = 0;
  client.publishMessage.mockImplementation(async () => ({code: 202, params: {seq: ++seq}}));
  const [a, b] = box.entries.values();
  await Promise.all([a.draft._retry(), b.draft._retry()]);
  await b.flight;
  expect(client.publishMessage.mock.calls.map(([msg]) => msg.content)).toEqual(['A', 'B']);
  expect(client.subscribe).toHaveBeenCalledTimes(1);
});

test.each(['text/x-drafty-fr', 'application/json'])('a rebound %s form response drops its old sequence only', async mime => {
  contact('new', 0);
  topic._attached = true;
  const content = {txt: 'yes', ent: [{tp: 'EX', data: {mime, val: {seq: 1, resp: {answer: 'yes'}}}}]};
  await box.enqueue(topic, {content}, id, 'old');
  await first().draft._retry();
  expect(client.publishMessage.mock.calls[0][0].content.ent[0].data.val).toEqual({resp: {answer: 'yes'}});
});
