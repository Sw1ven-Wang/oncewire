import ComposerSession from '../lib/composer-session.js';
import SendMessage from './send-message.jsx';

jest.mock('react-intl', () => ({defineMessages: x => x, injectIntl: x => x}));
jest.mock('../lib/formatters.js', () => ({}));
jest.mock('../lib/blob-helpers.js', () => ({}));

test.each([false, true])('serialize submissions through commit, forward=%s', async noInput => {
  const event = {preventDefault: jest.fn()};
  let resolve;
  const send = jest.fn(() => new Promise(done => { resolve = done; }));
  const form = new SendMessage({onSendMessage: send, topicName: 'grpOne', noInput});
  form.setState = patch => Object.assign(form.state, patch);
  const text = noInput ? '' : 'keep this';
  form.state.message = text;
  const first = form.handleSend(event);
  await form.handleSend(event);
  expect(send).toHaveBeenCalledTimes(1);
  resolve(false);
  await first;
  expect(form.state.message).toBe(text);
  send.mockResolvedValue(true);
  await form.handleSend(event);
  expect(form.state.message).toBe('');
  form.state.message = text;
  await form.handleSend(event);
  expect(send).toHaveBeenCalledTimes(3);
});

test('Enter confirms an IME candidate without submitting a message', () => {
  const form = new SendMessage({draft: '草稿', sendOnEnter: 'plain', onSendMessage: jest.fn()});
  form.handleKeyPress({key: 'Enter', nativeEvent: {isComposing: true}});
  expect(form.props.onSendMessage).not.toHaveBeenCalled();
  expect(form.state.message).toBe('草稿');
});

test.each([true, false])('N8 leaving during a local write preserves only unsaved text (saved=%s)', async saved => {
  const composer = new ComposerSession('host', 'alice', jest.fn());
  let resolve;
  const props = {composer, topicName: 'a', onSendMessage: () => new Promise(done => {resolve = done;})};
  const box = new SendMessage(props);
  box.setState = changes => Object.assign(box.state, changes);
  box.handleMessageTyping({target: {value: 'original'}});
  const writing = box.handleSend({preventDefault() {}});
  box.componentWillUnmount();
  expect(new SendMessage(props).state.message).toBe('original');
  resolve(saved);
  await writing;
  expect(new SendMessage(props).state.message).toBe(saved ? '' : 'original');
});

test('writing identical text again before the previous commit preserves the new draft', async () => {
  const composer = new ComposerSession('host', 'alice', jest.fn());
  let resolve;
  const props = {composer, topicName: 'a', onSendMessage: () => new Promise(done => {resolve = done;})};
  const box = new SendMessage(props);
  box.setState = changes => Object.assign(box.state, changes);
  const type = value => box.handleMessageTyping({target: {value}});
  type('same');
  const writing = box.handleSend({preventDefault() {}});
  type('');
  type('same');
  resolve(true);
  await writing;
  expect(new SendMessage(props).state.message).toBe('same');
});
