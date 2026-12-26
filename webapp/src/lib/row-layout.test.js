import { RowLayout } from './row-layout.js';

const rows = Array.from({length: 10000}, (_, i) => ({key: i + 1}));

test('height lookup honors real sizes and exact boundaries', () => {
  const layout = new RowLayout(rows, new Map([[1, 205.5], [2, 34]]));
  expect(layout.at(-40)).toBe(0);
  expect(layout.at(205.49)).toBe(0);
  expect(layout.at(205.5)).toBe(1);
  expect(layout.at(239.5)).toBe(2);
  expect(layout.at(Infinity)).toBe(9999);
});

test('stable anchor survives insertion, large reflow and prepend', () => {
  const original = new RowLayout(rows, new Map());
  const next = new RowLayout([{key: -1}, ...rows.slice(0, 232), {key: 'late'}, ...rows.slice(232)],
    new Map([[1, 450], ['late', 150]]));
  const a = original.range(5000, 720);
  const b = next.range(5000, 720);
  expect(b.start - a.start).toBe(2);
  expect(b.before - a.before).toBe(450 + 150);
  expect(b.after).toEqual(a.after);
  expect(b.end - b.start).toBeLessThan(80);
  expect(next.range(null, 720).after).toBe(0);
  expect(next.range(-1, 720).before).toBe(0);
});
