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

test('N7 pending uploads reserve the same 64 MiB budget across chats and never evict a failure', () => {
  const s = new ComposerSession('one', 'alice', jest.fn());
  const upload = {};
  s.track(upload, 'a', 'one', jest.fn(), 64 * 1024 * 1024);
  expect(s.track({}, 'b', 'two', jest.fn(), 1)).toBe(false);
  upload.finishUpload(true);
  expect(s.track({}, 'b', 'two', jest.fn(), 1)).toBe(false);
  expect(s.failures.map(f => f.name)).toEqual(['one']);
  s.remove(s.failures[0]);
  expect(s.track({}, 'b', 'two', jest.fn(), 1)).toBe(true);
});

test('N2 retry resolves the replacement topic and keeps failure until a new attempt takes over', () => {
  const s = new ComposerSession('one', 'alice', jest.fn());
  const upload = {}, retry = jest.fn();
  s.track(upload, 'usrB', 'file', retry, 1);
  upload.finishUpload(true);
  const topic = {name: 'usrB'};
  const view = {props: {tinode: {cacheGetTopic: () => topic}}};
  const entry = s.failures[0];
  s.retry(entry, view);
  expect(retry).toHaveBeenCalledWith(view, topic, entry);
  expect(s.failures).toEqual([entry]);
  const replacement = {};
  s.track(replacement, 'usrB', 'file', retry, 1, entry);
  expect(s.failures).toEqual([]);
  replacement.finishUpload(true);
  expect(s.failures).toHaveLength(1);
});

test('a recording over the budget is kept for a retry, but another cannot be started', () => {
  const s = new ComposerSession('one', 'alice', jest.fn());
  s.track({}, 'a', 'one', jest.fn(), 60 * 1024 * 1024);
  expect(s.full).toBe(false);
  const size = 5 * 1024 * 1024;
  expect(s.track({}, 'b', '', jest.fn(), size, undefined, true)).toBe(false);
  const [voice] = s.failures;
  expect(voice.topic).toBe('b');
  expect(s.full).toBe(true);
  expect(s.track({}, 'b', '', jest.fn(), size, voice, true)).toBe(false);
  expect(s.failures).toEqual([voice]);
  s.forget('a');
  expect(s.track({}, 'b', '', jest.fn(), size, voice, true)).toBe(true);
});

test('losing a chat returns its budget and ignores the late result', () => {
  const s = new ComposerSession('one', 'alice', jest.fn());
  const pending = {}, failed = {};
  s.track(failed, 'a', 'one', jest.fn(), 32 * 1024 * 1024);
  s.track(pending, 'a', 'two', jest.fn(), 32 * 1024 * 1024);
  s.track({}, 'b', 'three', jest.fn());
  failed.finishUpload(true);
  s.forget('a');
  pending.finishUpload(true);
  expect(s.failures).toEqual([]);
  expect(s.reserved()).toBe(0);
  expect(s.uploads.size).toBe(1);
});
