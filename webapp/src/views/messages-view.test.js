import MessagesView from './messages-view.jsx';
import ComposerSession from '../lib/composer-session.js';

jest.mock('react-intl', () => ({defineMessages: x => x, injectIntl: x => x}));
jest.mock('../lib/formatters.js', () => ({}));
jest.mock('../lib/blob-helpers.js', () => ({}));

test('a search rejoin clears the stale deleted flag without navigating away', () => {
  const topic = {_deleted: true};
  const props = {topic: 'grpA', tinode: {cacheGetTopic: () => topic}, connected: true};
  const state = {topic: 'grpA', deleted: true};
  const update = () => Object.assign(state, MessagesView.getDerivedStateFromProps(props, state));
  update();
  expect(state.deleted).toBe(true);
  topic._deleted = false;
  update();
  expect(state.deleted).toBe(false);
  topic._deleted = true;
  update();
  expect(state.deleted).toBe(true);
});

test.each(['_revoked', '_deleted'])('a stale submit cannot send after %s', async flag => {
  const sendMessage = jest.fn();
  const view = {
    state: {topic: 'grpA'},
    props: {tinode: {cacheGetTopic: () => ({[flag]: true})}, sendMessage}
  };
  expect(await MessagesView.prototype.sendMessage.call(view, 'text')).toBe(false);
  expect(sendMessage).not.toHaveBeenCalled();
});

test('a delayed submit after deletion cannot recreate a removed topic', async () => {
  const tinode = {getTopic: jest.fn(() => ({})), cacheGetTopic: () => undefined};
  const view = {state: {topic: 'grpA'}, props: {tinode, sendMessage: jest.fn()}};
  expect(await MessagesView.prototype.sendMessage.call(view, 'text')).toBe(false);
  expect(tinode.getTopic).not.toHaveBeenCalled();
  expect(view.props.sendMessage).not.toHaveBeenCalled();
});

test('opening a preview cancels the in-progress jump when the scroller detaches', () => {
  const view = {pendingJump: {}, cancelReads: jest.fn()};
  MessagesView.prototype.handleScrollReference.call(view, null);
  expect(view.pendingJump).toBeNull();
});

test('retrying a reply never borrows the current edit or destination', async () => {
  const topic = {name: 'grpA'};
  const sendMessage = jest.fn().mockResolvedValue(true);
  const view = {
    state: {topic: 'grpB', reply: {seq: 7, editing: true}},
    props: {tinode: {cacheGetTopic: id => id === topic.name ? topic : null}, sendMessage}
  };
  const context = {topic, reply: {seq: 3, content: {txt: 'quote'}}};
  await MessagesView.prototype.sendMessage.call(view, {txt: 'file'}, null, null, context);
  expect(sendMessage).toHaveBeenCalledWith(expect.anything(), null, null, {reply: '3'}, topic);
});

test.each(['AU', 'IM', 'EX'])('an attachment (%s) cannot include the active edit or ordinary draft', async tp => {
  const topic = {name: 'grpA'};
  const sendMessage = jest.fn().mockResolvedValue(true);
  const view = {
    state: {topic: topic.name, reply: {editing: true, seq: 5}, contentToEdit: 'editing'},
    props: {tinode: {cacheGetTopic: () => topic}, sendMessage,
      composer: {drafts: new Map([[topic.name, {text: 'secret'}]])}}
  };
  const content = {txt: ' ', ent: [{tp}]};
  const context = MessagesView.prototype.attachmentContext.call(view);
  await MessagesView.prototype.sendMessage.call(view, content, null, null, context);
  expect(sendMessage).toHaveBeenCalledWith(content, null, null, undefined, topic);
  expect(view.props.composer.drafts.get(topic.name).text).toBe('secret');
});

test.each(['_deleted', '_revoked'])('N2 early exit after %s restores the upload failure', async flag => {
  const topic = {name: 'usrB', [flag]: true};
  const uploader = {finishUpload: jest.fn()};
  const view = {state: {}, props: {sendMessage: jest.fn()}};
  const saved = await MessagesView.prototype.sendMessage.call(view, {}, Promise.resolve(), uploader, {topic});
  expect(saved).toBe(false);
  expect(view.props.sendMessage).not.toHaveBeenCalled();
  expect(uploader.finishUpload).toHaveBeenCalledWith(true);
});

test.each([
  ['reply', {seq: 7, content: {txt: 'secret'}}],
  ['edit', {seq: 7, editing: true, content: {txt: 'secret'}}]
])('sharing a contact card drops the unfinished %s of the previous chat', (_, reply) => {
  const topic = {
    isSelfType: () => false, p2pPeerDesc: () => null, isChannelType: () => false, aux: () => null,
    minMsgSeq: () => 0, maxMsgSeq: () => 0, maxClearId: () => 0, getAccessMode: () => null, acs: {}
  };
  const props = {topic: 'grpB', tinode: {getTopic: () => topic, cacheGetTopic: () => topic}, connected: false,
    forwardMessage: {content: {fn: 'Card'}, type: 'text/x-the-card'}};
  const next = MessagesView.getDerivedStateFromProps(props, {topic: 'grpA', reply, contentToEdit: 'secret'});
  expect(next.docPreview.object).toEqual({fn: 'Card'});
  expect(next.reply).toBeNull();
  expect(next.contentToEdit).toBeNull();
});

test.each([
  ['edit', {seq: 7, editing: true}, null],
  ['reply', {seq: 7, content: {txt: 'quote'}}, null],
  ['forward', {seq: null}, {msg: 'forwarded', head: {forwarded: 'grpA:1'}}]
])('a form button during %s sends its own message', async (_, reply, forwardMessage) => {
  const topic = {name: 'grpA'};
  const sendMessage = jest.fn().mockResolvedValue(true);
  const view = Object.create(MessagesView.prototype);
  Object.assign(view, {
    state: {topic: 'grpA', reply, contentToEdit: 'text'}, handleCancelReply: jest.fn(),
    props: {tinode: {cacheGetTopic: () => topic}, sendMessage, forwardMessage, composer: {}}
  });
  await view.handleFormResponse('pub', 'Yes', {seq: 3});
  expect(sendMessage).toHaveBeenCalledTimes(1);
  const [content, , , head] = sendMessage.mock.calls[0];
  expect(content.txt).toMatch(/^Yes/);
  expect(head).toBeUndefined();
  expect(view.handleCancelReply).not.toHaveBeenCalled();
});

test('a repeated retry click is silent, a full budget is not', () => {
  const previous = {};
  const session = new ComposerSession('one', 'alice', jest.fn());
  const view = Object.create(MessagesView.prototype);
  view.uploadBudgetError = jest.fn();
  const context = {session, topic: {name: 'grpA'}, previous};
  expect(view.trackUpload(context, {}, '', 1, jest.fn(), true)).toBe(false);
  expect(view.uploadBudgetError).not.toHaveBeenCalled();
  delete context.previous;
  expect(view.trackUpload(context, {}, '', 65 * 1024 * 1024, jest.fn(), true)).toBe(false);
  expect(view.uploadBudgetError).toHaveBeenCalledTimes(1);
  expect(session.failures).toHaveLength(1);
  session.close();
});
