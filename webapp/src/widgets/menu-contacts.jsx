import { iconLabel } from '../lib/icon-label.js';
import React from 'react';
import { IntlContext } from 'react-intl';

export default class MenuContacts extends React.PureComponent {
  // Render again when the language changes.
  static contextType = IntlContext;

  render() {
    return (
      <div>
        <a aria-label={iconLabel('newchat')} href="#" onClick={(e) => {e.preventDefault(); this.props.onNewTopic();}}><i className="material-icons">chat</i></a>
        &nbsp;
        <a aria-label={iconLabel('settings')} href="#" onClick={(e) => {e.preventDefault(); this.props.onSettings();}}><i className="material-icons">settings</i></a>
      </div>
    );
  }
};
