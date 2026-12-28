import React from 'react';
import { FormattedMessage } from 'react-intl';
import { PACKAGE_VERSION } from '../version.js';

export default function BuildLabel() {
  const [id, setId] = React.useState(PACKAGE_VERSION);
  React.useEffect(() => {
    const controller = new AbortController();
    fetch('/build-id.txt', {cache: 'no-store', signal: controller.signal})
      .then(response => response.ok && response.text())
      .then(text => {
        if (text && text.trim() && !text.includes('<')) {
          setId(text.trim());
        }
      }).catch(() => {});
    return () => controller.abort();
  }, []);
  return (
    <span className="small">
      <FormattedMessage id="build_label" defaultMessage="Modified build · {id}" values={{id}}
        description="Tells this version from the original one, followed by the build ID" />
    </span>
  );
}
