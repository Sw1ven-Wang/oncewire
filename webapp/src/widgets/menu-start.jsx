import { iconLabel } from '../lib/icon-label.js';
import React from 'react';
import { IntlContext } from 'react-intl';

export default class MenuStart extends React.PureComponent {
  // Render again when the language changes.
  static contextType = IntlContext;

  render() {
    return (
        <div>
          <a aria-label={iconLabel('signup')} href="#" onClick={(e) => {e.preventDefault(); this.props.onSignUp();}}><i className="material-icons">person_add</i></a>
          &nbsp;
          <a aria-label={iconLabel('settings')} href="#" onClick={(e) => {e.preventDefault(); this.props.onSettings();}}><i className="material-icons">settings</i></a>
        </div>
    );
  }
};
