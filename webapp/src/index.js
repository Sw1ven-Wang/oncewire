// Put all packages together.
// Used to generate umd/index.prod.js

import React from 'react';
import { createRoot } from 'react-dom/client';

import TinodeWeb from './views/tinode-web.jsx';
import LanguageProvider from './widgets/language-provider.jsx';
import { loadLanguage, markPage, startLanguage } from './lib/language.js';

// Render the app.
const root = createRoot(document.getElementById('mountPoint'));
loadLanguage(startLanguage(window.location.hash)).then(initial => {
  markPage(initial);
  root.render(
    React.createElement(LanguageProvider, {initial}, React.createElement(TinodeWeb, null))
  );
});
