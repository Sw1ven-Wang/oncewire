import ComposerSession from './composer-session.js';

beforeEach(() => {
  const tab = new Map();
  global.sessionStorage = {
    getItem: key => tab.get(key),
    setItem: (key, value) => tab.set(key, value),
    removeItem: key => tab.delete(key)
  };
});

afterEach(() => { delete global.sessionStorage; });

test('a reload restores only file reminders scoped to the account and server', () => {
  const current = new ComposerSession('one', 'alice', jest.fn());
  const upload = {};
  current.track(upload, 'grpA', 'a.txt', jest.fn());
  current.track({}, 'grpB', 'b.txt', jest.fn());
  current.drafts.set('grpA', 'private');
  upload.finishUpload(true);
  expect(current.failures).toHaveLength(1);
  expect(new ComposerSession('one', 'bob', jest.fn()).failures).toEqual([]);
  expect(new ComposerSession('two', 'alice', jest.fn()).failures).toEqual([]);
  const restored = new ComposerSession('one', 'alice', jest.fn());
  expect(restored.failures.map(f => f.topic)).toEqual(['grpA', 'grpB']);
  expect(restored.failures.every(f => !f.retry)).toBe(true);
  expect(restored.drafts.size).toBe(0);
});

test('removal consumes a retry once and logout ignores late failures', () => {
  const changed = jest.fn();
  const current = new ComposerSession('one', 'alice', changed);
  const first = {}, late = {};
  current.track(first, 'grpA', 'a.txt', jest.fn());
  current.track(late, 'grpB', 'b.txt', jest.fn());
  first.finishUpload(true);
  const failure = current.failures[0];
  expect(current.remove(failure)).toBe(true);
  expect(current.remove(failure)).toBe(false);
  current.drafts.set('grpA', 'draft');
  current.close();
  changed.mockClear();
  late.finishUpload(true);
  expect(changed).not.toHaveBeenCalled();
  expect(current.drafts.size).toBe(0);
  expect(new ComposerSession('one', 'alice', jest.fn()).failures).toEqual([]);
});
