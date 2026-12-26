// Large files being uploaded to the chat, or waiting for the user's decision.
import React from 'react';
import { FormattedMessage, defineMessages, injectIntl } from 'react-intl';

import { bytesToHumanSize } from '../lib/strformat.js';

const errors = defineMessages({
  network: {id: 'transfer_network', defaultMessage: 'No connection to the server. The uploaded part is kept.'},
  denied: {id: 'transfer_denied', defaultMessage: 'You cannot send files to this chat any more.'},
  expired: {id: 'transfer_expired', defaultMessage: 'The upload has expired. Retry to start it again.'},
  conflict: {id: 'transfer_conflict', defaultMessage: 'The server has a different copy of this upload. Retry to start it again.'},
  large: {id: 'transfer_large', defaultMessage: 'The file is larger than the server allows.'},
  corrupt: {id: 'transfer_corrupt', defaultMessage: 'The file was damaged on the way. Retry to upload it again.'},
  busy: {id: 'transfer_busy', defaultMessage: 'Too many unfinished uploads. Finish or cancel some of them, then retry.'},
  server: {id: 'transfer_server', defaultMessage: 'The server could not take the file. Try again later.'},
  send: {id: 'transfer_send', defaultMessage: 'The file is uploaded but the message is not sent.'},
  file: {id: 'transfer_file', defaultMessage: 'The file cannot be read. It may have been changed or moved. Select it again.'},
  different: {id: 'transfer_different', defaultMessage: 'This is a different file. Select the same file to continue.'}
});

const states = defineMessages({
  hashing: {id: 'transfer_hashing', defaultMessage: 'Checking the file'},
  uploading: {id: 'transfer_uploading', defaultMessage: 'Uploading'},
  paused: {id: 'transfer_paused', defaultMessage: 'Paused'},
  finishing: {id: 'transfer_finishing', defaultMessage: 'Finishing'},
  select: {id: 'transfer_select', defaultMessage: 'Upload interrupted. Select the same file again to continue.'}
});

class TransferList extends React.Component {
  componentDidMount() {
    this.listen();
  }

  componentDidUpdate() {
    this.listen();
  }

  componentWillUnmount() {
    if (this.manager) this.manager.onProgress = null;
  }

  // The manager is replaced upon a change of account.
  listen() {
    if (this.manager === this.props.manager) return;
    if (this.manager) this.manager.onProgress = null;
    this.manager = this.props.manager;
    if (this.manager) this.manager.onProgress = () => this.forceUpdate();
  }

  renderEntry(entry) {
    const {manager, intl} = this.props;
    const {state, error} = entry;
    const percent = Math.floor(entry.progress * 100);
    const problem = error || state === 'select';
    return (
      <div className="transfer" data-testid="transfer" data-state={state} key={entry.cmid}>
        <div className="transfer-text">
          <span className="transfer-name" title={entry.name}>{entry.name}</span>
          <span className={problem ? 'transfer-problem' : 'transfer-state'} role={problem ? 'alert' : null}>
            {intl.formatMessage(errors[error] || states[state])}
            {state === 'hashing' || state === 'uploading' || state === 'paused' ? ` ${percent}%` : null}
            {!problem ? ` · ${bytesToHumanSize(entry.size)}` : null}
          </span>
          {!problem ?
            <progress max="100" value={percent} aria-label={entry.name} /> : null}
        </div>
        {state === 'uploading' || state === 'hashing' ?
          <button type="button" data-testid="transfer-pause" onClick={() => manager.pause(entry)}>
            <FormattedMessage id="transfer_pause" defaultMessage="Pause" />
          </button> : null}
        {state === 'paused' ?
          <button type="button" data-testid="transfer-resume" onClick={() => manager.resume(entry)}>
            <FormattedMessage id="transfer_resume" defaultMessage="Continue" />
          </button> : null}
        {state === 'failed' ?
          <button type="button" data-testid="transfer-retry" onClick={() => manager.resume(entry)}>
            <FormattedMessage id="outbox_retry" defaultMessage="Retry" />
          </button> : null}
        {state === 'select' ?
          <label className="transfer-select">
            <input type="file" data-testid="transfer-file" onChange={e => {
              const file = e.target.files[0];
              e.target.value = '';
              if (file) manager.select(entry, file);
            }} />
            <FormattedMessage id="transfer_select_file" defaultMessage="Select the file" />
          </label> : null}
        {!entry.url || state === 'failed' ?
          <button type="button" data-testid="transfer-cancel" onClick={() => manager.cancel(entry)}>
            <FormattedMessage id="button_cancel" defaultMessage="Cancel" description="Button [Cancel]" />
          </button> : null}
      </div>
    );
  }

  render() {
    const entries = this.props.entries.filter(entry => entry.topic === this.props.topic);
    return entries.length ? <div className="transfers">{entries.map(entry => this.renderEntry(entry))}</div> : null;
  }
}

export default injectIntl(TransferList);
