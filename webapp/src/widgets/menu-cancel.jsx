import { iconLabel } from '../lib/icon-label.js';
// The X menu to be displayed in title bars.
import React from 'react';
import { IntlContext } from 'react-intl';

export default class MenuCancel extends React.PureComponent {
  // Render again when the language changes.
  static contextType = IntlContext;

  render() {
    return (
      <a aria-label={iconLabel('close')} href="#" onClick={(e) => {e.preventDefault(); this.props.onCancel();}}>
        <i className="material-icons">close</i>
      </a>
    );
  }
}
