import React from 'react';
import { defineMessages, injectIntl } from 'react-intl';
import { Tinode } from 'tinode-sdk';
import { deliveryMarker } from '../lib/utils.js';

const labels = defineMessages({
  sending: {id: 'outbox_sending', defaultMessage: 'Sending'},
  unconfirmed: {id: 'outbox_unconfirmed', defaultMessage: 'Unconfirmed'},
  failed: {id: 'outbox_failed', defaultMessage: 'Failed'},
  accepted: {id: 'outbox_accepted', defaultMessage: 'Accepted by server'},
  received: {id: 'outbox_received', defaultMessage: 'Delivered'},
  read: {id: 'outbox_read', defaultMessage: 'Read'},
  retry: {id: 'outbox_retry', defaultMessage: 'Retry'},
  reupload: {id: 'outbox_reupload', defaultMessage: 'Attachment missing. Please upload it again.'},
  queued: {id: 'outbox_queued', defaultMessage: 'Waiting for earlier messages'},
  rate: {id: 'outbox_rate', defaultMessage: 'Sending too fast, will be sent automatically'},
  rate_unavailable: {id: 'outbox_rate_unavailable', defaultMessage: 'Cannot check the sending limit. Will retry automatically.'},
  overload: {id: 'outbox_overload', defaultMessage: 'The server is busy, will be sent automatically'},
  discard: {id: 'outbox_discard', defaultMessage: 'Delete draft'},
  edited: {
    id: 'message_edited_marker',
    defaultMessage: ', edited',
    description: 'Marker indicating that the message was edited'
  }
});

const statuses = {
  [Tinode.MESSAGE_STATUS_QUEUED]: 'sending',
  [Tinode.MESSAGE_STATUS_SENDING]: 'sending',
  [Tinode.MESSAGE_STATUS_FAILED]: 'unconfirmed',
  [Tinode.MESSAGE_STATUS_FATAL]: 'failed',
  [Tinode.MESSAGE_STATUS_SENT]: 'accepted',
  [Tinode.MESSAGE_STATUS_RECEIVED]: 'received',
  [Tinode.MESSAGE_STATUS_READ]: 'read'
};

function ReceivedMarker({intl, received, retry, discard, reupload, throttled, timestamp, edited}) {
  const status = statuses[received];
  const pending = status === 'unconfirmed' || status === 'failed';
  const icon = status === 'unconfirmed' ? {name: 'schedule'} : deliveryMarker(received) || {name: 'access_time'};
  const statusText = status && intl.formatMessage(status === 'sending' && labels[throttled] || labels[status]);
  return (
    <span className="timestamp">
      {!pending && status !== 'sending' && timestamp.toLocaleTimeString(intl.locale, {timeStyle: 'short'})}
      {edited && intl.formatMessage(labels.edited)}
      {status && <span data-testid="msg-status" data-status={status} title={statusText}>
        {' '}<i className={'material-icons small ' + (icon.color || '')}>{icon.name}</i>
        {' '}<span className="status-text">{statusText}</span>
      </span>}
      {status === 'failed' && reupload && <span className="reupload">{intl.formatMessage(labels.reupload)}</span>}
      {pending && retry && <button type="button" data-testid="msg-retry" onClick={retry}>
        {intl.formatMessage(labels.retry)}
      </button>}
      {status === 'failed' && discard && <button type="button" onClick={discard}>
        {intl.formatMessage(labels.discard)}
      </button>}
    </span>
  );
}

export default injectIntl(ReceivedMarker);
