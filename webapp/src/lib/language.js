// Interface language: what to start with, how to load it and how to show it on the page.
import HashNavigation from './navigation.js';
import en from '../i18n.min/en.json';
import zh from '../i18n.min/zh.json';

// Offered in the interface. Other translations are incomplete and work only as '#?hl=de'.
export const LANGUAGES = {zh: '中文', en: 'English'};

const DEFAULT_LANGUAGE = 'zh';
const STORAGE_KEY = 'language';

// Chinese and English are always at hand, so switching works offline. Others are loaded when needed.
const messageLoader = {
  'ar': _ => import('../i18n.min/ar.json'),
  'de': _ => import('../i18n.min/de.json'),
  'en': _ => en,
  'es': _ => import('../i18n.min/es.json'),
  'fr': _ => import('../i18n.min/fr.json'),
  'id': _ => import('../i18n.min/id.json'),
  'it': _ => import('../i18n.min/it.json'),
  'ko': _ => import('../i18n.min/ko.json'),
  'pt': _ => import('../i18n.min/pt.json'),
  'ro': _ => import('../i18n.min/ro.json'),
  'ru': _ => import('../i18n.min/ru.json'),
  'th': _ => import('../i18n.min/th.json'),
  'uk': _ => import('../i18n.min/uk.json'),
  'vi': _ => import('../i18n.min/vi.json'),
  'zh': _ => zh,
  'zh-TW': _ => import('../i18n.min/zh-TW.json')
};

// List of languages that are written right-to-left.
const rtl = ['ar', 'fa', 'he', 'ur'];

// The language in the URL is for this visit only, the one selected in the interface is remembered.
export function startLanguage(hash) {
  const saved = localStorage.getItem(STORAGE_KEY);
  return HashNavigation.parseUrlHash(hash).params.hl ||
    (Object.hasOwn(LANGUAGES, saved) ? saved : DEFAULT_LANGUAGE);
}

// Find the locale for dates and numbers, and the translation to use with it:
// the full name first, then without the region code, then English.
export function resolveLanguage(name) {
  let locale;
  try {
    // Make sure names like 'en_GB' and 'en-gb' become 'en-GB'.
    [locale] = Intl.getCanonicalLocales(name.replace(/_/g, '-'));
  } catch {
    locale = 'en';
  }
  const lang = [locale, locale.split('-')[0]].find(key => Object.hasOwn(messageLoader, key)) || 'en';
  return {locale, lang};
}

export async function loadLanguage(name) {
  const {locale, lang} = resolveLanguage(name);
  const messages = await messageLoader[lang]();
  return {locale, lang, messages: messages.default || messages};
}

// Set language and direction of the HTML element.
export function markPage({lang}) {
  const html = document.documentElement;
  html.setAttribute('lang', lang);
  if (rtl.includes(lang)) {
    html.setAttribute('dir', 'rtl');
  } else {
    html.removeAttribute('dir');
  }
}

export function saveLanguage(name) {
  localStorage.setItem(STORAGE_KEY, name);
  // Otherwise the language in the URL would win after a reload.
  const {hash} = window.location;
  if (HashNavigation.parseUrlHash(hash).params.hl) {
    window.history.replaceState(window.history.state, '', '#' + HashNavigation.removeUrlParam(hash, 'hl'));
  }
}

// Repeat a text already shown to the user in the new language. Texts which are not
// a plain translated message, such as an error from the server, stay as they are.
export function translateAgain(text, from, to) {
  const id = text && Object.keys(from).find(key => from[key] === text);
  return id && to[id] || text;
}
