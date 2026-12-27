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
