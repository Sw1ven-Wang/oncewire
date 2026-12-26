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
