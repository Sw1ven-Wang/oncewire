import VisibleReads, { visibleSequences } from './visible-reads.js';

beforeEach(() => jest.useFakeTimers());
afterEach(() => jest.useRealTimers());

test('blur cancels dwell and a row entering later must earn its own delay', () => {
  let rows = new Set([41, 42]);
  const send = jest.fn();
  const reads = new VisibleReads(1500, () => rows, send);
  reads.update();
  jest.advanceTimersByTime(1499);
  reads.cancel();
  jest.advanceTimersByTime(2000);
  expect(send).not.toHaveBeenCalled();
  reads.update();
  jest.advanceTimersByTime(1000);
  rows = new Set([42, 43]);
  reads.update();
  jest.advanceTimersByTime(500);
  expect(send.mock.calls).toEqual([[42]]);
  rows.clear();
  jest.advanceTimersByTime(1000);
  expect(send.mock.calls).toEqual([[42]]);
});

test('only rows intersecting both panel and viewport, with a focused foreground window', () => {
  global.document = {hidden: false, hasFocus: () => true};
  global.window = {innerWidth: 800, innerHeight: 500};
  const topic = {isSubscribed: () => true, read: 13, maxMsgSeq: () => 90};
  const rect = top => ({top, bottom: top + 40, height: 40, left: 0, right: 100, width: 100});
  const panel = {getBoundingClientRect: () => rect(100),
    querySelectorAll: () => [[14, 60], [15, 90], [16, 130], [17, 140], [999999999, 112]]
      .map(([seq, top]) => ({dataset: {seq}, getBoundingClientRect: () => rect(top)}))};
  expect([...visibleSequences(panel, topic)]).toEqual([15, 16]);
  document.hidden = true;
  expect(visibleSequences(panel, topic).size).toBe(0);
  document.hidden = false;
  document.hasFocus = () => false;
  expect(visibleSequences(panel, topic).size).toBe(0);
  delete global.document;
  delete global.window;
});
