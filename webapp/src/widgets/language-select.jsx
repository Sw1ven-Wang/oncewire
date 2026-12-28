// Interface language selector. Languages are always shown by their own names.
import React from 'react';
import { useIntl } from 'react-intl';

import { LanguageContext } from './language-provider.jsx';
import { LANGUAGES } from '../lib/language.js';

export default function LanguageSelect() {
  const {formatMessage} = useIntl();
  const {lang, change} = React.useContext(LanguageContext);

  return (
    <div className="language-select" role="radiogroup" aria-label={formatMessage({
        id: 'language',
        defaultMessage: 'Language',
        description: 'Name of the interface language selector'
      })}>
      {Object.entries(LANGUAGES).map(([code, name]) =>
        <label key={code} lang={code}>
          <input type="radio" name="language-select" value={code} checked={lang == code}
            onChange={_ => change(code)} />
          {name}
        </label>)}
    </div>
  );
}
