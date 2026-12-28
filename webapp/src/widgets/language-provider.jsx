// Shows the application in the selected language and switches it without reloading the page.
import React from 'react';
import { IntlProvider } from 'react-intl';

import { loadLanguage, markPage, saveLanguage } from '../lib/language.js';

export const LanguageContext = React.createContext(null);

export default function LanguageProvider({initial, children}) {
  const [language, setLanguage] = React.useState(initial);

  const change = React.useCallback(async name => {
    const next = await loadLanguage(name);
    saveLanguage(name);
    // Icon labels read the language from the page: mark it before rendering.
    markPage(next);
    setLanguage(next);
  }, []);

  return (
    <LanguageContext.Provider value={{lang: language.lang, change}}>
      <IntlProvider locale={language.locale} messages={language.messages} textComponent={React.Fragment}>
        {children}
      </IntlProvider>
    </LanguageContext.Provider>
  );
}
