import MessageWindow from './message-window.jsx';

function mount(panel, row) {
  const list = new MessageWindow({onLayout: jest.fn()});
  list.root.current = {querySelector: () => row, querySelectorAll: () => row ? [row] : []};
  list.panel = {getBoundingClientRect: () => ({top: 10, bottom: 610}), clientHeight: 600, ...panel};
  return list;
}

test('reflow restores the captured row and fractional viewport offset', () => {
  const list = mount({scrollTop: 500, scrollHeight: 3000}, {
    dataset: {seq: '50'}, getBoundingClientRect: () => ({top: 130.5, bottom: 200})
  });
  list.anchor = {key: 50, offset: -10.25};
  list.following = false;
  list.adjust();
  expect(list.panel.scrollTop).toBe(630.75);
});

test('following stays enabled on an unread jump in a list shorter than one screen', () => {
  const list = mount({scrollTop: 0, scrollHeight: 600}, null);
  list.following = false;
  list.target = {key: 'unread', align: 'start'};
  list.adjust();
  expect(list.following).toBe(true);
});

test('a viewport away from the end does not start following a new tail', () => {
  const list = mount({scrollTop: 400, scrollHeight: 2000}, null);
  list.scroll();
  expect(list.following).toBe(false);
  list.panel.scrollHeight += 300;
  list.adjust();
  expect(list.panel.scrollTop).toBe(400);
  list.panel.scrollTop = 1690;
  list.scroll();
  expect(list.following).toBe(true);
});

test('a render before the scroll event adopts the new position instead of the old anchor', () => {
  let top = 10;
  const list = mount({scrollTop: 500, scrollHeight: 3000}, {
    dataset: {seq: '50'}, getBoundingClientRect: () => ({top, bottom: top + 70})
  });
  list.following = false;
  list.adjust();
  list.panel.scrollTop = 540;
  top = -30;
  list.getSnapshotBeforeUpdate();
  list.adjust();
  expect(list.panel.scrollTop).toBe(540);
});

test('a redraw before a long scrollbar seek cannot pull the reader back across a spacer', () => {
  let top = 10;
  const list = mount({scrollTop: 500, scrollHeight: 90000}, {
    dataset: {seq: '50'}, getBoundingClientRect: () => ({top, bottom: top + 70})
  });
  list.following = false;
  list.adjust();
  list.panel.scrollTop = 45500;
  top -= 45000;
  list.getSnapshotBeforeUpdate();
  list.adjust();
  expect(list.panel.scrollTop).toBe(45500);
});

test('a scroll event that arrives after a change of width keeps the anchor', () => {
  let top = 10;
  const list = mount({scrollTop: 500, scrollHeight: 3000, clientWidth: 700}, {
    dataset: {seq: '50'}, getBoundingClientRect: () => ({top, bottom: top + 70})
  });
  list.following = false;
  list.adjust();
  // Rows above became taller and pushed the anchor down.
  list.panel.clientWidth = 400;
  top = 90;
  list.scroll();
  expect(list.panel.scrollTop).toBe(580);
});
