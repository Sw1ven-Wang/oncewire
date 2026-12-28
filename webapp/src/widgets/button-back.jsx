import { iconLabel } from '../lib/icon-label.js';
// The <- button to be displayed in title bars.
import React from 'react';
import { IntlContext } from 'react-intl';

export default class ButtonBack extends React.PureComponent {
  // Render again when the language changes.
  static contextType = IntlContext;

  render() {
    return (
      <a aria-label={iconLabel('back')} href="#" onClick={(e) => {e.preventDefault(); this.props.onBack();}}>
        <i className="material-icons">arrow_back</i>
      </a>
    );
  }
}
