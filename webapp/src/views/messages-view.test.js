import MessagesView from './messages-view.jsx';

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
