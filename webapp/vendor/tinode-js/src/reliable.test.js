import { Tinode } from './tinode.js';
import CommError from './comm-error.js';

const id = 'original-message-id';
const ts = new Date();
const data = {topic: 'grpTest', from: 'usrMe', seq: 7, ts, head: {'x-im-cmid': id}, content: 'same'};
const ctrl = {code: 202, ts, params: {seq: 7, dup: true}};
let client, topic;
function queue(cmid = id) {
  return topic.queueDraft({topic: topic.name, content: 'same', head: {'x-im-cmid': cmid}});
}
function messages() {
  const result = [];
  topic.messages(msg => result.push(msg));
  return result;
}

beforeEach(() => {
  jest.useFakeTimers();
  client = new Tinode({memoryOnly: true, transport: 'ws'});
  client._myUID = 'usrMe';
  topic = client.getTopic('grpTest');
  topic._attached = true;
});
afterEach(() => jest.useRealTimers());

test('publishDraft propagates a rejection and marks a definite failure', async () => {
  const error = new CommError('denied', 403);
  client.publishMessage = jest.fn().mockRejectedValue(error);
  const pub = topic.createMessage('same');
  await expect(topic.publishDraft(pub)).rejects.toBe(error);
  expect(pub).toMatchObject({_failed: true, _fatal: true, _sending: false});
});

test('guards the individual pub and rejects an empty confirmation', async () => {
  client.publishMessage = jest.fn().mockResolvedValue(undefined);
  const pub = queue();
  const pending = topic.publishMessage(pub);
  await expect(topic.publishMessage(pub)).rejects.toThrow('already');
  await expect(pending).rejects.toThrow('Missing');
  expect(client.publishMessage).toHaveBeenCalledTimes(1);
});

test.each(['echo first', 'ack first', 'history first'])('%s merges local and remote copies', async order => {
  if (order === 'history first') {
    topic._routeData({...data});
    queue();
  } else {
    const pub = queue();
    client.publishMessage = jest.fn().mockResolvedValue(ctrl);
    const pending = topic.publishMessage(pub);
    if (order === 'echo first') {
      topic._routeData({...data});
    }
    expect(await pending).toBe(ctrl);
  }
  topic._routeData({...data});
  expect(messages()).toMatchObject([{seq: 7, content: 'same'}]);
  expect(topic.msgStatus(messages()[0])).toBe(Tinode.MESSAGE_STATUS_SENT);
});

test('deleted duplicate wins over echo and late history', async () => {
  const pub = queue();
  client.publishMessage = jest.fn().mockResolvedValue({...ctrl, params: {...ctrl.params, deleted: true}});
  const pending = topic.publishMessage(pub);
  topic._routeData({...data});
  await pending;
  topic._routeData({...data});
  expect(messages()).toHaveLength(0);
});

test('different senders and separate clicks stay distinct', () => {
  queue();
  queue('another-message-id');
  topic._routeData({...data, from: 'usrOther'});
  expect(messages()).toHaveLength(3);
  topic._routeData({...data, seq: 8});
  expect(messages()).toHaveLength(3);
});

test('wire timeout, fresh request IDs and conflict parameters', async () => {
  const packets = [];
  client._connection.sendText = text => packets.push(JSON.parse(text).pub);
  const draft = queue();
  const first = expect(topic.publishMessage(draft, 8000)).rejects.toMatchObject({code: 504});
  await jest.advanceTimersByTimeAsync(8000);
  await first;
  const retry = topic.publishMessage(draft, 8000);
  expect(packets[1].id).not.toBe(packets[0].id);
  expect(packets[1].head).toEqual(packets[0].head);
  client._connection.onMessage(JSON.stringify({ctrl: {id: packets[1].id, code: 409,
    text: 'message id conflict', params: {what: 'cmid'}}}));
  await expect(retry).rejects.toMatchObject({code: 409, params: {what: 'cmid'}});
});

test('late acknowledgement after the deadline reconciles the retained draft', async () => {
  let id;
  client._connection.sendText = text => { id = JSON.parse(text).pub.id; };
  const pub = queue();
  const timeout = expect(topic.publishMessage(pub, 8000)).rejects.toMatchObject({code: 504});
  await jest.advanceTimersByTimeAsync(8000);
  await timeout;
  client._connection.onMessage(JSON.stringify({ctrl: {...ctrl, id}}));
  expect(messages()).toMatchObject([{seq: 7}]);
});

test('disconnect cancels the deadline and is never a definitive rejection', async () => {
  client._connection.sendText = () => {};
  const pending = topic.publishMessage(queue(), 8000);
  client._connection.onDisconnect(new Error('offline'), 418);
  await expect(pending).rejects.toMatchObject({transport: true});
  expect(client._pendingPromises).toEqual({});
  expect(topic.getClientMessage(id)._failed).toBe(true);
});

test('out-of-order broadcasts with holes deduplicate by topic and sequence', () => {
  const other = client.getTopic('grpElsewhere');
  const incoming = {...data, from: 'usrPeer'};
  for (const seq of [15, 7, 15, 9, 7]) {
    topic._routeData({...incoming, seq});
  }
  other._routeData({...incoming, topic: other.name, seq: 7});
  expect(messages().map(msg => msg.seq)).toEqual([7, 9, 15]);
  expect(topic.maxMsgSeq()).toBe(15);
  expect(other.findMessage(7).topic).toBe(other.name);
  expect(topic.getClientMessage(id)).toBeUndefined();
});

test('legacy drafts including call invitations still advance the topic sequence', async () => {
  const pub = topic.createMessage('call');
  client.publishMessage = jest.fn().mockResolvedValue({code: 202, ts, params: {seq: 11}});
  await topic.publishDraft(pub);
  expect(topic.maxMsgSeq()).toBe(11);
  expect(messages()).toHaveLength(1);
});

test('delivery and read receipts upgrade an accepted message', () => {
  topic._routeData({...data});
  const msg = topic.findMessage(7);
  topic._users.usrOther = {user: 'usrOther', recv: 7};
  expect(topic.msgStatus(msg)).toBe(Tinode.MESSAGE_STATUS_RECEIVED);
  topic._users.usrOther.read = 7;
  expect(topic.msgStatus(msg)).toBe(Tinode.MESSAGE_STATUS_READ);
});

test('term on me only invalidates the named attachment', () => {
  const me = client.getMeTopic();
  me._attached = true;
  me._routePres({what: 'term', src: topic.name});
  expect(topic.isSubscribed()).toBe(false);
  expect(me.isSubscribed()).toBe(true);
  me._routePres({what: 'term', src: 'grpMissing'});
  expect(me.isSubscribed()).toBe(true);
  for (const src of ['me', '']) {
    me._attached = true;
    me._routePres({what: 'term', src});
    expect(me.isSubscribed()).toBe(false);
  }
});

test('late subscribe acknowledgement cannot undo a term', async () => {
  topic._resetSub();
  client.subscribe = jest.fn().mockResolvedValue({code: 200, topic: topic.name});
  const pending = topic.subscribe();
  topic._resetSub();
  await pending.catch(() => {});
  expect(topic.isSubscribed()).toBe(false);
});

test('history after an early count tracks real gaps and ignores local drafts', async () => {
  const receive = pkt => client._connection.onMessage(JSON.stringify(pkt));
  topic.seq = 4;
  queue();
  receive({ctrl: {code: 208, topic: topic.name, params: {what: 'data', count: 4}}});
  for (const seq of [4, 1, 3, 4]) {
    receive({data: {topic: topic.name, from: 'usrOther', content: 'text', seq, ts}});
  }
  await jest.advanceTimersByTimeAsync(1);
  expect(topic.msgHasMoreMessages(0, 5, false)).toEqual([{low: 2, hi: 3}]);
  receive({data: {topic: topic.name, from: 'usrOther', content: 'text', seq: 2, ts}});
  await jest.advanceTimersByTimeAsync(1);
  expect(messages().slice(0, 4).map(m => m.seq)).toEqual([1, 2, 3, 4]);
  expect(topic.msgHasMoreMessages(0, 5, false)).toEqual([]);
});

test('newest history arriving first does not create an overlapping trailing gap', () => {
  topic.seq = 4;
  for (const seq of [4, 1]) {
    topic._routeData({...data, from: 'usrOther', seq});
  }
  expect(topic.msgHasMoreMessages(0, 5, true)).toEqual([{low: 2, hi: 4}]);
  queue();
  expect(topic.msgHasMoreMessages(0, 5, true)).toEqual([{low: 2, hi: 4}]);
});

test('a retained attachment needs a separate history request on 304', async () => {
  topic._resetSub();
  client.subscribe = jest.fn().mockResolvedValue({code: 304, topic: topic.name});
  client.getMeta = jest.fn().mockResolvedValue({code: 208});
  const query = topic.startMetaQuery().withLaterData(100).build();
  await topic.subscribe(query);
  expect(topic.isSubscribed()).toBe(true);
  expect(client.getMeta).toHaveBeenCalledWith(topic.name, query);
});

test('if catch-up fails after a retained join, recovery must retry the query', async () => {
  topic._resetSub();
  client.subscribe = jest.fn().mockResolvedValue({code: 304, topic: topic.name});
  client.getMeta = jest.fn().mockRejectedValueOnce(new CommError('retry', 503))
    .mockResolvedValueOnce({code: 208});
  const query = topic.startMetaQuery().withLaterData(100).build();
  await expect(topic.subscribe(query)).rejects.toMatchObject({code: 503});
  await topic.subscribe(query);
  expect(client.getMeta).toHaveBeenCalledTimes(2);
  expect(topic.isSubscribed()).toBe(true);
});

test.each([503, 504])('failed leave %i forces the next open to resubscribe', async code => {
  client.leave = jest.fn().mockRejectedValue({code});
  await expect(topic.leave(false)).rejects.toMatchObject({code});
  expect(topic.isSubscribed()).toBe(false);
  client.subscribe = jest.fn().mockResolvedValue({code: 200, topic: topic.name});
  await topic.subscribe();
  expect(client.subscribe).toHaveBeenCalledTimes(1);
});

test('read never follows a send, push, zero or a stale device snapshot', () => {
  client.note = jest.fn();
  topic.read = 5;
  topic._routeData({...data});
  topic._updateReceived(12, 'usrMe');
  topic.noteRead(0);
  topic.noteRead();
  expect(topic.read).toBe(5);
  expect(client.note).not.toHaveBeenCalled();
  topic._processMetaDesc({seq: 100, read: 90, unread: 4});
  client.getMeTopic()._processMetaSubs([{topic: topic.name, seq: 100, read: 50, unread: 49}]);
  expect(topic.read).toBe(90);
  expect(topic.unread).toBe(4);
  client.getMeTopic()._processMetaSubs([{topic: topic.name, seq: 100, read: 90, unread: 0}]);
  expect(topic.unread).toBe(0);
  topic.noteRead(50);
  expect(client.note).not.toHaveBeenCalled();
});

test('205 evicted without unsub still invalidates read permission', async () => {
  client.onTopicRevoked = jest.fn(t => t.clearHistory());
  topic._routeData({...data});
  client._connection.onMessage(JSON.stringify({ctrl: {code: 205, text: 'evicted',
    topic: topic.name, params: {unsub: false}}}));
  await jest.advanceTimersByTimeAsync(1);
  expect(topic.isSubscribed()).toBe(false);
  expect(messages()).toHaveLength(0);
  expect(client.onTopicRevoked).toHaveBeenCalledWith(topic);
});

test('lost read is retried until confirmed and peer reads never refresh contacts', () => {
  client.note = jest.fn();
  const me = client.getMeTopic();
  me._refreshContact = jest.fn();
  topic._routeInfo({what: 'read', from: 'usrOther', seq: 4});
  expect(me._refreshContact).not.toHaveBeenCalled();
  topic._processMetaDesc({seq: 10, read: 3, unread: 7});
  topic.noteRead(7);
  expect(topic.read).toBe(3);
  topic._processMetaDesc({seq: 10, read: 3, unread: 7});
  expect(client.note).toHaveBeenCalledTimes(2);
  topic._processMetaDesc({seq: 10, read: 7, unread: 3});
  topic._processMetaDesc({seq: 10, read: 7, unread: 3});
  expect(client.note).toHaveBeenCalledTimes(2);
  expect(topic.read).toBe(7);
});

test('counter-only meta cannot create contacts or change their access or presence', () => {
  const me = client.getMeTopic();
  topic.online = true;
  topic._revoked = true;
  topic.unread = 0;
  client.onTopicAccess = jest.fn();
  me._routeMeta({sub: [{topic: 'grpLeft', seq: 4, read: 0, unread: 4},
    {topic: topic.name, seq: 5, read: 2, unread: 3}]});
  expect(client.isTopicCached('grpLeft')).toBe(false);
  expect(topic.online).toBe(true);
  expect(topic.unread).toBe(0);
  expect(client.onTopicAccess).not.toHaveBeenCalled();
  topic._revoked = false;
  topic._processMetaDesc({seq: 9, read: 4, unread: 5});
  topic._routeMeta({desc: {seq: 8, read: 5, unread: 2}});
  expect(topic.unread).toBe(5);
  me._routeMeta({sub: [{topic: topic.name, seq: 10, read: 3, unread: 7}]});
  expect(topic.unread).toBe(5);
  topic._routeMeta({desc: {seq: 10, read: 5, unread: 4}});
  expect(topic.unread).toBe(4);
  expect(topic.online).toBe(true);
});

test('detached reconciliation defers a lost receipt until next attachment', async () => {
  client.note = jest.fn();
  topic.noteRead(6);
  topic._resetSub();
  topic._processMetaDesc({seq: 6, read: 1});
  expect(client.note).toHaveBeenCalledTimes(1);
  client.subscribe = jest.fn().mockResolvedValue({code: 200, topic: topic.name});
  await topic.subscribe();
  expect(client.note).toHaveBeenCalledTimes(2);
  expect(client.note).toHaveBeenLastCalledWith(topic.name, 'read', 6);
});

test('render and window trimming retain original action targets and draft retry identity', () => {
  client.note = jest.fn();
  topic._routeData({...data, seq: 1, head: {}, content: 'original'});
  topic._routeData({...data, seq: 2, head: {replace: ':1'}, content: 'edited'});
  const draft = queue('local');
  draft._retry = jest.fn();
  expect(topic.displayMessage(1)).toMatchObject({seq: 1, _origSeq: 2, content: 'edited'});
  expect(topic.latestMsgVersion(1).seq).toBe(2);
  expect(messages().map(m => m.seq)).toEqual([1, draft.seq]);
  topic.trimHistoryBefore(3);
  expect(topic.findMessage(1)).toBeUndefined();
  expect(topic.latestMsgVersion(1)).toBeFalsy();
  expect(topic.getClientMessage('local')).toBe(draft);
  expect(messages()[0]._retry).toBe(draft._retry);
});

test('two-step counts update known chats without undoing a read opt-out', () => {
  const me = client.getMeTopic();
  topic._readDisabled = true;
  topic.unread = 1;
  topic._routeMeta({desc: {seq: 5, read: 0, unread: 5}});
  expect(topic._readDisabled).toBe(true);
  expect(topic.unread).toBe(1);
  topic._readDisabled = false;
  me._routeMeta({sub: [{topic: topic.name, seq: 5, read: 5, unread: 0}]});
  expect(topic.unread).toBe(0);
  expect(topic.read).toBe(5);
});

test('a new group listed under its temporary name follows the rename', async () => {
  const group = client.getTopic('new123');
  client.subscribe = jest.fn().mockResolvedValue({code: 200, topic: 'grpReal', ts, params: {}});
  const pending = group.subscribe();
  // The contact list was refreshed before the server had replied.
  group.topic = group.name;
  await pending;
  expect(group.name).toBe('grpReal');
  expect(group.topic).toBe('grpReal');
  expect(client.isTopicCached('new123')).toBe(false);
});
