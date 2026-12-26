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
