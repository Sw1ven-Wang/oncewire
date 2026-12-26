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
