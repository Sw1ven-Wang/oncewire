/** @jest-environment node */
import { loadLanguage, resolveLanguage, saveLanguage, startLanguage, translateAgain } from './language.js';

const store = new Map();
beforeEach(() => {
  store.clear();
  global.localStorage = {getItem: key => store.get(key) ?? null, setItem: (key, value) => store.set(key, value)};
  global.window = {location: {hash: ''}, history: {state: null, replaceState: jest.fn()}};
});

test('Chinese is the default, then the saved choice, then the URL for this visit', () => {
  expect(startLanguage('')).toBe('zh');
  saveLanguage('en');
  expect(startLanguage('')).toBe('en');
  expect(startLanguage('#?hl=de')).toBe('de');
  expect(startLanguage('')).toBe('en');
});

test('a damaged saved value is ignored', () => {
  for (const value of ['', 'constructor', '{"a":1}']) {
    store.set('language', value);
    expect(startLanguage('')).toBe('zh');
  }
});

test('choosing a language removes the one in the URL and keeps the rest', () => {
  window.location.hash = '#reset/x?hl=zh&code=1';
  saveLanguage('en');
  expect(window.history.replaceState).toHaveBeenCalledWith(null, '', '#reset/x?code=1');
});

test('locale names fall back to the base language and to English', () => {
  expect(resolveLanguage('zh_TW')).toEqual({locale: 'zh-TW', lang: 'zh-TW'});
  expect(resolveLanguage('en-gb')).toEqual({locale: 'en-GB', lang: 'en'});
  expect(resolveLanguage('zh_CN')).toEqual({locale: 'zh-CN', lang: 'zh'});
  expect(resolveLanguage('ja')).toEqual({locale: 'ja', lang: 'en'});
  expect(resolveLanguage('constructor').lang).toBe('en');
  expect(resolveLanguage('@@')).toEqual({locale: 'en', lang: 'en'});
});

test('Chinese and English have the same messages, all translated', async () => {
  const [zh, en] = await Promise.all(['zh', 'en'].map(loadLanguage));
  expect(Object.keys(zh.messages).sort()).toEqual(Object.keys(en.messages).sort());
  expect(Object.values({...zh.messages, ...en.messages}).every(Boolean)).toBe(true);
  expect(Object.entries(en.messages).filter(([, text]) => /[\u4e00-\u9fff]/.test(text))).toEqual([]);
});

test('a shown message is repeated in the new language, other text is kept', () => {
  const zh = {a: '无连接'}, en = {a: 'No connection'};
  expect(translateAgain('无连接', zh, en)).toBe('No connection');
  expect(translateAgain('server said so', zh, en)).toBe('server said so');
  expect(translateAgain('', zh, en)).toBe('');
  expect(translateAgain(undefined, zh, en)).toBe(undefined);
});
