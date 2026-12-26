import React from 'react';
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
  return <span className="small">改造版 · {id}</span>;
}
