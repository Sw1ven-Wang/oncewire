/* This is just a static page to display when no conversation is selected. */
import React from 'react';
import { FormattedMessage } from 'react-intl';

import { Tinode } from 'tinode-sdk';

import { APP_NAME } from '../config.js';

export default class LogoView extends React.PureComponent {
  render() {
    const version = APP_NAME + ' (' + Tinode.getLibrary() + ')';
    return (
      <div id="dummy-view">
        {this.props.signedIn ?
          <div id="start-hint">
            <img id="logo" alt="" src="img/logo.svg" />
            <h2><FormattedMessage id="start_title" defaultMessage="Select a chat"
              description="Title of the page shown when no chat is open" /></h2>
            <p><FormattedMessage id="start_hint"
              defaultMessage="Pick one from the list on the left, or use the icon above it to start a new chat."
              description="What to do when no chat is open" /></p>
          </div> : null}
        <div id="about-versions">
          <p><a href="https://github.com/Sw1ven-Wang/oncewire">Oncewire</a></p>
          <p><FormattedMessage id="label_client" defaultMessage="Client:"
            description="Label for a client version" /> {version}</p>
          <p><FormattedMessage id="label_server" defaultMessage="Server:"
            description="Label for a server version" /> {this.props.signedIn ?
              `${this.props.serverVersion} (${this.props.serverAddress})` : this.props.serverAddress}</p>
        </div>
      </div>
    );
  }
};
