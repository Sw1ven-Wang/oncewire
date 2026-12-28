import { iconLabel } from '../lib/icon-label.js';
import { menuPoint } from '../lib/keyboard.js';
import { memberCount } from '../lib/member-count.js';
// Panel with a chat.

import VisibleReads, { visibleSequences } from '../lib/visible-reads.js';
import React, { Suspense } from 'react';
import { FormattedMessage, defineMessages, injectIntl } from 'react-intl';

import { Drafty, Tinode, TheCard } from 'tinode-sdk';

const CallPanel = React.lazy(_ => import('../widgets/call-panel.jsx'));
import MessageWindow from '../widgets/message-window.jsx';
import ChatMessage from '../widgets/chat-message.jsx';
import ContactBadges from '../widgets/contact-badges.jsx';
const DocPreview = React.lazy(_ => import('../widgets/doc-preview.jsx'));
import ErrorPanel from '../widgets/error-panel.jsx';
import GroupSubs from '../widgets/group-subs.jsx';
const ImagePreview = React.lazy(_ => import('../widgets/image-preview.jsx'));
import Invitation from '../widgets/invitation.jsx';
import LetterTile from '../widgets/letter-tile.jsx';
import LoadSpinner from '../widgets/load-spinner.jsx';
import LogoView from './logo-view.jsx';
import MetaMessage from '../widgets/meta-message.jsx';
import PinnedMessages from '../widgets/pinned-messages.jsx';
import SendMessage from '../widgets/send-message.jsx';
import TransferList from '../widgets/transfer-list.jsx';
const TheCardPreview = React.lazy(_ => import('../widgets/the-card-preview.jsx'));
const VideoPreview = React.lazy(_ => import('../widgets/video-preview.jsx'));

import { DEFAULT_P2P_ACCESS_MODE, EDIT_PREVIEW_LENGTH, IMAGE_PREVIEW_DIM,
  KEYPRESS_DELAY, MESSAGES_PAGE, MAX_EXTERN_ATTACHMENT_SIZE, MAX_IMAGE_DIM,
  MAX_INBAND_ATTACHMENT_SIZE, READ_DELAY, QUOTED_REPLY_LENGTH, VIDEO_PREVIEW_DIM } from '../config.js';
import { CALL_STATE_OUTGOING_INITATED, CALL_STATE_IN_PROGRESS } from '../constants.js';
import { attachmentMime, blobToBase64, fileToBase64, imageScaled, importVCard, makeImageUrl } from '../lib/blob-helpers.js';
import HashNavigation from '../lib/navigation.js';
import { CHUNKED_MIN_SIZE } from '../lib/transfers.js';
import { bytesToHumanSize, relativeDateFormat, shortDateFormat } from '../lib/strformat.js';

// Start loading older messages within this distance from the top.
const FETCH_PAGE_TRIGGER = 40;

const messages = defineMessages({
  online_now: {
    id: 'online_now',
    defaultMessage: 'online now',
    description: 'Indicator that the user or topic is currently online',
  },
  last_seen: {
    id: 'last_seen_timestamp',
    defaultMessage: 'Last seen: {timestamp}',
    description: 'Label for the timestamp of when the user or topic was last online'
  },
  not_found: {
    id: 'title_not_found',
    defaultMessage: 'Not found',
    description: 'Title shown when topic is not found'
  },
  channel: {
    id: 'channel',
    defaultMessage: 'channel',
    description: 'Subtitle shown for channels in MessagesView instead of last seen'
  },
  file_attachment_too_large: {
    id: 'file_attachment_too_large',
    defaultMessage: 'The file size {size} exceeds the {limit} limit.',
    description: 'Error message when attachment is too large'
  },
  invalid_content: {
    id: 'invalid_content',
    defaultMessage: 'invalid content',
    description: 'Shown when the message is unreadable'
  },
  editing_message: {
    id: 'editing_message',
    defaultMessage: 'Editing',
    description: 'Title over message editing preview'
  },
  drag_file: {
    id: 'drag_file',
    defaultMessage: 'Drag file here',
    description: 'Prompt on the file drag-n-drop overlay banner'
  },
  self_topic_name: {
    id: 'self_topic_name',
    defaultMessage: 'Saved messages',
    description: 'Name of self topic for UI'
  },
  subscriber_count: {
    id: 'subscriber_count',
    defaultMessage: '{count, plural, ' +
      'one {{count, number} subscriber} ' +
      'two {{count, number} subscribers} ' +
      'three {{count, number} subscribers} ' +
      'few {{count, number} subscribers} ' +
      'many {{count, number} subscribers} ' +
      'other {{count, number} subscribers}}',
    description: 'Count of channel subscribers'
  },
  member_count: {
    id: 'member_count',
    defaultMessage: '{count, plural, ' +
      'one {{count, number} member} ' +
      'two {{count, number} members} ' +
      'three {{count, number} members} ' +
      'few {{count, number} members} ' +
      'many {{count, number} members} ' +
      'other {{count, number} members}}',
    description: 'Count of group topic members'
  },
  cannot_parse_vcard: {
    id: 'cannot_parse_vcard',
    defaultMessage: 'Cannot parse vCard file.',
    description: 'Error message when vCard file cannot be parsed'
  }
});

// Normalize synchronous XHR setup failures into the same retry path as
// failed HTTP responses.
async function uploadBlob(uploader, blob) {
  return uploader.upload(blob);
}

// Checks if the access permissions are granted but not yet accepted.
function isUnconfirmed(acs) {
  if (acs) {
    const ex = acs.getExcessive() || '';
    return acs.isJoiner('given') && (ex.includes('R') || ex.includes('W'));
  }
  return false;
}

function isPeerRestricted(acs) {
  if (acs) {
    const ms = acs.getMissing() || '';
    return acs.isJoiner('want') && (ms.includes('R') || ms.includes('W'));
  }
  return false;
}

function shouldPresentCallPanel(callState) {
  // Show call panel if either:
  // - call is outgoing (and the client is waiting for the other side to pick up) or,
  // - call is already in progress.
  return callState == CALL_STATE_OUTGOING_INITATED || callState == CALL_STATE_IN_PROGRESS;
}

class MessagesView extends React.Component {
  constructor(props) {
    super(props);

    this.state = MessagesView.getDerivedStateFromProps(props, {});

    this.componentSetup = this.componentSetup.bind(this);
    this.leave = this.leave.bind(this);
    this.sendMessage = this.sendMessage.bind(this);
    this.sendImageAttachment = this.sendImageAttachment.bind(this);
    this.sendVideoAttachment = this.sendVideoAttachment.bind(this);
    this.sendFileAttachment = this.sendFileAttachment.bind(this);
    this.sendAudioAttachment = this.sendAudioAttachment.bind(this);
    this.sendTheCardAttachment = this.sendTheCardAttachment.bind(this);
    this.sendKeyPress = this.sendKeyPress.bind(this);
    this.subscribe = this.subscribe.bind(this);
    this.handleScrollReference = this.handleScrollReference.bind(this);
    this.mountDnDEvents = this.mountDnDEvents.bind(this);
    this.handleScrollEvent = this.handleScrollEvent.bind(this);
    this.handleDescChange = this.handleDescChange.bind(this);
    this.handleSubsUpdated = this.handleSubsUpdated.bind(this);
    this.handleMessageUpdate = this.handleMessageUpdate.bind(this);
    this.handleAuxUpdate = this.handleAuxUpdate.bind(this);
    this.handleAllMessagesReceived = this.handleAllMessagesReceived.bind(this);
    this.handleInfoReceipt = this.handleInfoReceipt.bind(this);
    this.handleExpandMedia = this.handleExpandMedia.bind(this);
    this.handleClosePreview = this.handleClosePreview.bind(this);
    this.handleCallPanelToggle = this.handleCallPanelToggle.bind(this);
    this.handleFormResponse = this.handleFormResponse.bind(this);
    this.uploadBudgetError = this.uploadBudgetError.bind(this);
    this.handleContextClick = this.handleContextClick.bind(this);
    this.handleShowMessageContextMenu = this.handleShowMessageContextMenu.bind(this);
    this.handleNewChatAcceptance = this.handleNewChatAcceptance.bind(this);
    this.handleEnablePeer = this.handleEnablePeer.bind(this);
    this.handleAttachFile = this.handleAttachFile.bind(this);
    this.handleAttachImageOrVideo = this.handleAttachImageOrVideo.bind(this);
    this.handleCancelUpload = this.handleCancelUpload.bind(this);
    this.goToLatestMessage = this.goToLatestMessage.bind(this);
    this.handleFileDrop = this.handleFileDrop.bind(this);

    this.handlePickReply = this.handlePickReply.bind(this);
    this.handleEditMessage = this.handleEditMessage.bind(this);
    this.handleCancelReply = this.handleCancelReply.bind(this);
    this.handleQuoteClick = this.handleQuoteClick.bind(this);
    this.handleUnpinMessage = this.handleUnpinMessage.bind(this);
    this.handleCallHangup = this.handleCallHangup.bind(this);

    this.isDragEnabled = this.isDragEnabled.bind(this);
    this.handleDragStart = this.handleDragStart.bind(this);
    this.handleDragIn = this.handleDragIn.bind(this);
    this.handleDragOut = this.handleDragOut.bind(this);
    this.handleDrag = this.handleDrag.bind(this);
    this.handleDrop = this.handleDrop.bind(this);

    this.chatMessageRefs = {};
    this.list = React.createRef();
    this.getOrCreateMessageRef = this.getOrCreateMessageRef.bind(this);

    // Keeps track of the drag event.
    // Need a counter b/c the browser's 'drag' events may fire multiple times
    // when the user takes the mouse pointer over the container:
    // for the component itself and for all nested/child elements.
    this.dragCounter = 0;
    this.dndRef = null;

    this.reads = new VisibleReads(READ_DELAY,
      () => {
        const sync = this.props.sync;
        const topic = sync?.current;
        const win = sync?.windows.get(topic?.name);
        if (this.pendingJump || !win?.positioned || topic.name !== this.state.topic) {
          return null;
        }
        const visible = visibleSequences(this.messagesScroller, topic);
        // An edit can be the only unread packet and have no row of its own.
        // Give it the same foreground delay without marking any skipped row.
        const through = visible && win.nextRead();
        if (through > (topic._reportedRead || 0)) {
          visible.add(through);
        }
        return visible;
      },
      rows => {
        const sync = this.props.sync;
        const topic = sync.current;
        const seq = sync.window(topic).displayed(rows);
        if (seq) {
          topic.noteRead(seq);
        }
      });
    this.cancelReads = () => this.reads.cancel();
    this.updateReads = () => {
      if (document.hidden || !document.hasFocus()) {
        this.cancelReads();
      } else if (!this.readFrame) {
        this.readFrame = requestAnimationFrame(() => {
          this.readFrame = null;
          this.reads.update();
        });
      }
    };

    this.keyPressTimer = null;
  }

  getOrCreateMessageRef(seqId) {
    if (this.chatMessageRefs[seqId]) {
      return this.chatMessageRefs[seqId];
    }
    const ref = React.createRef();
    this.chatMessageRefs[seqId] = ref;
    return ref;
  }

  componentDidMount() {
    this.unmounted = false;
    document.addEventListener('visibilitychange', this.updateReads);
    window.addEventListener('focus', this.updateReads);
    window.addEventListener('blur', this.cancelReads);
    this.updateReads();

    // Drag and drop events
    this.mountDnDEvents(this.dndRef);

    this.componentSetup({}, {});
  }

  componentWillUnmount() {
    this.unmounted = true;
    document.removeEventListener('visibilitychange', this.updateReads);
    window.removeEventListener('focus', this.updateReads);
    window.removeEventListener('blur', this.cancelReads);
    this.pendingJump = null;
    cancelAnimationFrame(this.readFrame);
    this.cancelReads();
    this.leave(this.state.topic);

    // Drag and drop events
    if (this.dndRef) {
      this.dndRef.removeEventListener('dragstart', this.handleDragStart);
      this.dndRef.removeEventListener('dragenter', this.handleDragIn);
      this.dndRef.removeEventListener('dragleave', this.handleDragOut);
      this.dndRef.removeEventListener('dragover', this.handleDrag);
      this.dndRef.removeEventListener('drop', this.handleDrop);
    }
  }

  componentDidUpdate(prevProps, prevState) {
    const win = this.props.sync?.windows.get(this.state.topic);
    if (win?.positioned && win.divider && !win.located && this.list.current) {
      win.located = true;
      this.list.current.jump('unread', 'start');
    }
    this.updateReads();
    this.componentSetup(prevProps, prevState);
    if (this.props.intl.locale != prevProps.intl.locale && Tinode.isSelfTopicName(this.props.topic)) {
      this.setState({title: this.props.intl.formatMessage(messages.self_topic_name)});
    }
  }

  componentSetup(prevProps, prevState) {
    const topic = this.props.tinode ? this.props.tinode.getTopic(this.state.topic) : undefined;
    if (this.state.topic != prevState.topic) {
      this.pendingJump = null;
      this.previewPosition = null;
      this.cancelReads();
      if (prevState.topic && !Tinode.isNewGroupTopicName(prevState.topic)) {
        this.leave(prevState.topic);
        if (prevState.rtcPanel) {
          this.handleCallHangup(prevState.topic, prevProps.callSeq);
        }
      }

      if (topic) {
        topic.onInstanceChanged = () => {
          this.pendingJump = this.previewPosition = null;
          this.cancelReads();
        };
        topic.onData = this.handleMessageUpdate;
        topic.onAllMessagesReceived = this.handleAllMessagesReceived;
        topic.onInfo = this.handleInfoReceipt;
        topic.onMetaDesc = this.handleDescChange;
        topic.onSubsUpdated = this.handleSubsUpdated;
        topic.onPres = this.handleSubsUpdated;
        topic.onAuxUpdated = this.handleAuxUpdate;
      }
    }

    if (topic) {
      if ((this.state.topic != prevState.topic) || (this.props.myUserId && !prevProps.myUserId)) {
        if (this.props.myUserId) {
          this.subscribe(topic);
        }
      } else if (topic.isSubscribed() && this.state.isReader && !prevState.isReader) {
        // If reader status has changed and data became available.
        this.props.sync?.request(topic, true);
      } else if (this.props.ready && !prevProps.ready) {
        // Connection restored (e.g. wake from sleep): resubscribe to the currently open topic.
        this.subscribe(topic);
      }
    }
  }

  static getDerivedStateFromProps(nextProps, prevState) {
    let nextState = {};
    if (!nextProps.topic) {
      // Default state: no topic.
      nextState = {
        minSeqId: -1,
        maxSeqId: -1,
        latestClearId: -1,
        onlineSubs: [],
        topic: null,
        title: '',
        avatar: null,
        isVerified: false,
        isStaff: false,
        isDangerous: false,
        deleted: false,
        docPreview: null,
        imagePreview: null,
        imagePostview: null,
        videoPreview: null,
        videoPostview: null,
        rtcPanel: null,
        minimizedCallPanel: false,
        typingIndicator: false,
        newMessages: 0,
        fetchingMessages: false,
        peerMessagingDisabled: false,
        channel: false,
        reply: null,
        contentToEdit: null,
        showGoToLastButton: false,
        dragging: false,
        pins: [],
        pinsLoaded: false,
        selectedPin: 0,
        subsVersion: 0
      };
    } else if (nextProps.topic != prevState.topic) {
      const topic = nextProps.tinode.getTopic(nextProps.topic);

      nextState = {
        topic: nextProps.topic,
        deleted: topic._deleted,
        docPreview: null,
        imagePreview: null,
        imagePostview: null,
        videoPreview: null,
        videoPostview: null,
        rtcPanel: null,
        minimizedCallPanel: false,
        typingIndicator: false,
        newMessages: 0,
        fetchingMessages: false,
        showGoToLastButton: false,
        contentToEdit: null,
        dragging: false,
        selectedPin: 0
      };

      if (nextProps.forwardMessage) {
        if (nextProps.forwardMessage.content) {
          const content = nextProps.forwardMessage.content;
          const size = content?.length || (content?.size || 0);
          nextState.docPreview = {
            object: content,
            type: nextProps.forwardMessage.type,
            size: size
          };
          // A quote or an edit belongs to the chat it was started in.
          nextState.reply = null;
        } else {
          // We are forwarding a message. Show preview.
          nextState.reply = {
            content: nextProps.forwardMessage.preview,
            seq: null
          };
        }
      } else {
        nextState.reply = null;
      }

      if (topic) {
        // Topic exists.
        const subs = [];

        if (nextProps.connected) {
          topic.subscribers((sub) => {
            if (sub.online && sub.user != nextProps.myUserId) {
              subs.push(sub);
            }
          });
        }

        Object.assign(nextState, {
          onlineSubs: subs
        });

        if (topic.isSelfType()) {
          Object.assign(nextState, {
            title: nextProps.intl.formatMessage(messages.self_topic_name),
            avatar: true
          });
        } else if (topic.public) {
          Object.assign(nextState, {
            title: topic.public.fn,
            avatar: makeImageUrl(topic.public.photo)
          });
        } else {
          Object.assign(nextState, {
            title: '',
            avatar: null
          });
        }

        const peer = topic.p2pPeerDesc();
        if (peer) {
          Object.assign(nextState, {
            peerMessagingDisabled: isPeerRestricted(peer.acs)
          });
        } else if (prevState.peerMessagingDisabled) {
          Object.assign(nextState, {
            peerMessagingDisabled: false
          });
        }
        Object.assign(nextState, {
          minSeqId: topic.minMsgSeq(),
          maxSeqId: topic.maxMsgSeq(),
          latestClearId: topic.maxClearId(),
          channel: topic.isChannelType(),
          pins: (topic.aux('pins') || []).slice(),
          pinsLoaded: false
        });

        if (nextProps.callTopic == topic.name && shouldPresentCallPanel(nextProps.callState)) {
          nextState.rtcPanel = nextProps.callTopic;
        }
      } else {
        // Invalid topic.
        Object.assign(nextState, {
          minSeqId: -1,
          maxSeqId: -1,
          latestClearId: -1,
          onlineSubs: [],
          title: '',
          avatar: null,
          peerMessagingDisabled: false,
          channel: false,
          pins: [],
          pinsLoaded: false
        });
      }
    } else {
      // A search result may open before the rejoin acknowledgement arrives.
      const topic = nextProps.tinode.cacheGetTopic(nextProps.topic);
      nextState.deleted = !topic || !!topic._deleted;
      // We are still in same topic. Show the call panel if necessary.
      if (nextProps.callTopic == prevState.topic && !prevState.rtcPanel &&
          shouldPresentCallPanel(nextProps.callState)) {
        nextState.rtcPanel = nextProps.callTopic;
      }
    }

    if (nextProps.topic && nextProps.sync?.revoked.has(nextProps.topic)) {
      Object.assign(nextState, {
        pins: [], reply: null, contentToEdit: null, imagePostview: null, videoPostview: null,
        imagePreview: null, videoPreview: null, docPreview: null, onlineSubs: []
      });
    }
    if (nextProps.acs) {
      if (nextProps.acs.isWriter() != prevState.isWriter) {
        nextState.isWriter = !prevState.isWriter;
      }
      if (nextProps.acs.isReader() != prevState.isReader) {
        nextState.isReader = !prevState.isReader;
      }
      if (nextProps.acs.isAdmin() != prevState.isAdmin) {
        nextState.isAdmin = !prevState.isAdmin;
      }
      if (!nextProps.acs.isReader('given') != prevState.readingBlocked) {
        nextState.readingBlocked = !prevState.readingBlocked;
      }
      if (nextProps.acs.isSharer() != prevState.isSharer) {
        nextState.isSharer = !prevState.isSharer;
      }
    } else {
      if (prevState.isWriter) {
        nextState.isWriter = false;
      }
      if (prevState.isReader) {
        nextState.isReader = false;
      }
      if (prevState.isAdmin) {
        nextState.isAdmin = false;
      }
      if (!prevState.readingBlocked) {
        prevState.readingBlocked = true;
      }
      if (prevState.isSharer) {
        nextState.isSharer = false;
      }
    }

    if (isUnconfirmed(nextProps.acs) == !prevState.unconformed) {
      nextState.unconfirmed = !prevState.unconformed;
    }

    // A local contact preview has no server permissions yet. The first
    // outbox attempt obtains them, before publishing anything.
    if (nextProps.topic && nextProps.tinode.cacheGetTopic(nextProps.topic)?._previewPeer) {
      Object.assign(nextState, {isWriter: true, isReader: true, readingBlocked: false, unconfirmed: false});
    }

    // Clear subscribers online when there is no connection.
    if (!nextProps.connected && prevState.onlineSubs && prevState.onlineSubs.length > 0) {
      nextState.onlineSubs = [];
    }

    return nextState;
  }

  subscribe(topic) {
    if (!this.props.ready || !this.props.sync) return;
    // All routes (including cards and direct hashes) converge here. An
    // explicit access mode, even "N", belongs to an existing relationship.
    if (!topic._previewPeer && topic.isP2PType() && !topic.isSubscribed() &&
        !topic._revoked && !topic._deleted && topic.acs.mode == null) {
      this.props.onPeerPreview(topic);
    }
    if (topic._previewPeer) {
      return;
    }
    const newTopic = this.props.newTopicParams?._topicName === this.props.topic;
    if (!newTopic) {
      this.props.sync.open(topic)?.then(() => {
        if (this.props.sync?.current === topic && topic.isSubscribed()) {
          this.props.onNewTopicCreated(topic.name, topic.name);
        }
      });
      return;
    }
    // The user may leave before the reply arrives.
    const requested = this.props.topic;
    topic.subscribe(undefined, this.props.newTopicParams)
      .then(ctrl => {
        if (this.unmounted || this.props.topic !== requested) {
          this.props.onNewTopicCreated(requested, ctrl.topic);
          return;
        }
        if (ctrl.code == 303) {
          // Redirect to another topic requested.
          HashNavigation.navigateTo(HashNavigation.setUrlTopic('', ctrl.params.topic));
          return;
        }
        if (this.state.topic != ctrl.topic) {
          this.setState({topic: ctrl.topic});
        }
        if (this.state.deleted) {
          this.setState({deleted: false});
        }
        this.props.sync.open(topic);
        this.props.onNewTopicCreated(requested, ctrl.topic);
        // Only call invitations are disposable. The outbox owns all reliable retries.
        const discard = [];
        topic.queuedMessages(pub => {
          if (!pub._sending && pub.head?.webrtc) {
            discard.push(pub.seq);
          }
        });
        discard.forEach(seq => topic.flushMessage(seq));
      })
      .catch(err => {
        console.error("Failed to create", requested, err);
        this.props.onNewTopicFailed(requested, err);
      });
  }

  leave(oldTopicName) {
    if (!oldTopicName || !this.props.tinode.isTopicCached(oldTopicName)) {
      return;
    }

    const oldTopic = this.props.tinode.getTopic(oldTopicName);
    if (this.props.sync?.current === oldTopic) {
      this.props.sync.release();
    }
    // Clear callbacks before waiting for a leave response. A later re-open
    // may already have installed a different set by the time it arrives.
    oldTopic.onInstanceChanged = oldTopic.onData = oldTopic.onAllMessagesReceived = oldTopic.onInfo = undefined;
    oldTopic.onMetaDesc = oldTopic.onSubsUpdated = oldTopic.onPres = oldTopic.onAuxUpdated = undefined;
    if (oldTopic.isSubscribed()) {
      oldTopic.leave(false).catch(() => {});
    }
  }

  // Don't use React.createRef as the ref.current is not available in componentDidMount in this component.
  handleScrollReference(node) {
    this.messagesScroller = node;
    this.cancelReads();
    if (!node) this.pendingJump = null;
  }

  // Get older messages and show/hide [go to latest message] button.
  handleScrollEvent(event) {
    const away = !this.list.current?.following;
    if (away !== this.state.showGoToLastButton || (!away && this.state.newMessages)) {
      this.setState({showGoToLastButton: away, newMessages: away ? this.state.newMessages : 0});
    }

    this.updateReads();
    const sync = this.props.sync;
    const topic = sync?.current;
    if (topic && event.target.scrollTop <= FETCH_PAGE_TRIGGER && topic.isSubscribed()) {
      const win = sync.window(topic);
      if (!win.preview && win.start > 1 && win.state === 'idle') {
        sync.request(topic, false, win.olderUnread ? 100 : MESSAGES_PAGE);
      }
    }
  }

  /* Mount drag and drop events */
  mountDnDEvents(dnd) {
    if (dnd) {
      dnd.addEventListener('dragstart', this.handleDragStart);
      dnd.addEventListener('dragenter', this.handleDragIn);
      dnd.addEventListener('dragleave', this.handleDragOut);
      dnd.addEventListener('dragover', this.handleDrag);
      dnd.addEventListener('drop', this.handleDrop);
      this.dndRef = dnd;
    }
  }

  goToLatestMessage() {
    this.cancelReads();
    this.list.current?.jump(null, 'end');
    this.setState({newMessages: 0, showGoToLastButton: false});
  }

  handleDescChange(desc) {
    if (Tinode.isSelfTopicName(this.props.topic)) {
      this.setState({
        title: this.props.intl.formatMessage(messages.self_topic_name),
        avatar: true
      });
    } else if (desc.public) {
      this.setState({
        title: desc.public.fn,
        avatar: makeImageUrl(desc.public.photo)
      });
    } else {
      this.setState({
        title: '',
        avatar: null
      });
    }

    if (desc.acs) {
      this.setState({
        isWriter: desc.acs.isWriter(),
        isReader: desc.acs.isReader(),
        isAdmin: desc.acs.isAdmin(),
        readingBlocked: !desc.acs.isReader('given'),
        unconfirmed: isUnconfirmed(desc.acs),
      });
    }
  }

  handleSubsUpdated() {
    if (this.state.topic) {
      const subs = [];
      const topic = this.props.tinode.getTopic(this.state.topic);
      topic.subscribers(sub => {
        if (sub.online && sub.user != this.props.myUserId) {
          subs.push(sub);
        }
      });
      const newState = {onlineSubs: subs, subsVersion: this.state.subsVersion + 1};
      const peer = topic.p2pPeerDesc();
      if (peer) {
        Object.assign(newState, {
          peerMessagingDisabled: isPeerRestricted(peer.acs)
        });
      } else if (this.state.peerMessagingDisabled) {
        Object.assign(newState, {
          peerMessagingDisabled: false
        });
      }
      this.setState(newState);
    }
  }

  // The 'msg' could be false-ish if some message ranges were deleted.
  handleMessageUpdate(msg) {
    if (!this.state.topic) {
      return;
    }
    const topic = this.props.tinode.getTopic(this.state.topic);
    if (!msg) {
      // msg could be null if one or more messages were deleted.
      // Updating state to force redraw.
      this.setState({latestClearId: topic.maxClearId(), maxSeqId: topic.maxMsgSeq(), minSeqId: topic.minMsgSeq()});
      return;
    }

    clearTimeout(this.keyPressTimer);
    const away = this.list.current && !this.list.current.following;
    const max = topic.maxMsgSeq();
    this.setState(prev => ({
      maxSeqId: max, minSeqId: topic.minMsgSeq(), typingIndicator: false,
      newMessages: away && !msg.head?.replace && msg.seq > prev.maxSeqId && msg.seq === max ?
        prev.newMessages + 1 : prev.newMessages
    }));
  }

  handleAllMessagesReceived(count) {
    if (!count || !this.state.topic) {
      return;
    }

    // Load pinned message too (if any);
    if (!this.state.pinsLoaded) {
      // This needs to be guarded to avoid an infinite loop.
      // The loop may happen if some pinned messages are deleted.
      const topic = this.props.tinode.getTopic(this.state.topic);
      this.setState({pinsLoaded: true}, _ => {
        topic.getPinnedMessages();
      });
    } else {
      this.setState({pinsLoaded: false});
    }
  }

  handleAuxUpdate(aux) {
    const pins = (aux['pins'] || []).slice();
    let selectedPin = this.state.selectedPin;
    if (pins.length > this.state.pins.length) {
      // New pins added, show the latest.
      selectedPin = 0;
    } else if (selectedPin >= pins.length) {
      selectedPin =  Math.max(0, pins.length - 1);
    }
    this.setState({pins: pins, selectedPin: selectedPin});
  }

  handleInfoReceipt(info) {
    switch (info.what) {
      case 'kp': {
        clearTimeout(this.keyPressTimer);
        this.keyPressTimer = setTimeout(_ => this.setState({typingIndicator: false}), KEYPRESS_DELAY + 1000);
        if (!this.state.typingIndicator) {
          this.setState({typingIndicator: true});
        }
        break;
      }
      case 'read':
      case 'recv':
        // Redraw due to changed recv/read status.
        this.forceUpdate();
        break;
      default:
        console.info("Other change in topic: ", info.what);
    }
  }

  handleExpandMedia(content) {
    if (!content) {
      return;
    }

    if (content.video) {
      this.setState({videoPostview: content});
    } else {
      this.setState({imagePostview: content});
    }
  }

  handleClosePreview() {
    if (this.state.imagePreview && this.state.imagePreview.url) {
      URL.revokeObjectURL(this.state.imagePreview.url);
    }
    if (this.state.videoPreview && this.state.videoPreview.url) {
      URL.revokeObjectURL(this.state.videoPreview.url);
    }
    this.setState({
      imagePostview: null,
      imagePreview: null,
      docPreview: null,
      videoPreview: null,
      videoPostview: null,
    });
    this.props.onCancelForwardMessage();
  }

  handleFormResponse(action, text, data) {
    if (action == 'pub') {
      // Not a part of the message being edited, replied to or forwarded.
      this.sendMessage(Drafty.attachJSON(Drafty.parse(text), data), null, null,
        {...this.attachmentContext(), reply: null});
    } else if (action == 'url') {
      const url = new URL(data.ref);
      const params = url.searchParams;
      for (let key in data.resp) {
        if (data.resp.hasOwnProperty(key)) {
          params.set(key, data.resp[key]);
        }
      }
      ['name', 'seq'].forEach(key => {
        if (data[key]) {
          params.set(key, data[key]);
        }
      });
      params.set('uid', this.props.myUserId);
      params.set('topic', this.state.topic);
      url.search = params;
      window.open(url, '_blank', 'noopener,noreferrer');
    } else {
      console.info("Unknown action in form", action);
    }
  }

  handleContextClick(e) {
    e.preventDefault();
    e.stopPropagation();
    this.props.showContextMenu({ topicName: this.state.topic, ...menuPoint(e) });
  }

  handleShowMessageContextMenu(params, messageSpecificMenuItems) {
    if (params.userFrom == 'chan') {
      params.userFrom = this.state.topic;
      params.userName = this.state.title;
    }
    params.topicName = this.state.topic;
    const menuItems = messageSpecificMenuItems || [];
    const topic = this.props.tinode.getTopic(params.topicName);
    if (topic) {
      // Self -> (1) always hard-delete with [Delete] title.
      // P2P -> (1) hard-delete if allowed and not too old, (2) always soft-delete.
      // Group -> (1) hard-delete if allowed and not too old or owner, (2) always soft-delete.
      if (topic.isSelfType()) {
        // Hard-delete with plain [Delete] title.
        menuItems.push('message_delete_generic');
      } else {
        if (!topic.isChannelType()) {
          // P2P or normal group: always allow to soft-delete.
          menuItems.push('message_delete');
        }

        const acs = topic.getAccessMode();
        if (acs && acs.isDeleter()) {
          // Owner can always hard-delete regardless of age.
          let canDelete = acs.isOwner();
          if (!canDelete) {
            // Not owner: check message age if configured on the server.
            const maxDelAge = this.props.tinode.getServerParam(Tinode.MSG_DELETE_AGE, 0) | 0;
            // Make sure the message is not too old. This check is here just to make the UI
            // more user-friendly. The server will enforce the limit regardless of this.
            canDelete = maxDelAge == 0 || (maxDelAge > 0 && params.timestamp ?
              params.timestamp.getTime() > (new Date().getTime() - maxDelAge * 1000) : false);
          }
          if (canDelete) {
            // [Delete for All] title.
            menuItems.push('message_delete_hard');
          }
        }
      }
    }
    this.props.showContextMenu(params, menuItems);
  }

  handleNewChatAcceptance(action) {
    this.props.onNewChat(this.state.topic, action);
  }

  handleEnablePeer(e) {
    e.preventDefault();
    this.props.onChangePermissions(this.state.topic, DEFAULT_P2P_ACCESS_MODE, this.state.topic);
  }

  sendKeyPress(audio) {
    const topic = this.props.tinode.getTopic(this.state.topic);
    if (topic.isSubscribed()) {
      if (audio) {
        topic.noteRecording(true);
      } else {
        topic.noteKeyPress();
      }
    }
  }

  // Bind the destination and quote before starting any file reads, canvas
  // work or uploads. Retries receive this snapshot even after a remount.
  attachmentContext() {
    return {
      session: this.props.composer,
      topic: this.props.tinode.cacheGetTopic(this.state.topic),
      reply: this.state.reply?.editing ? null : this.state.reply
    };
  }

  uploadBudgetError() {
    this.props.onError(this.props.intl.formatMessage({
      id: 'upload_budget', defaultMessage: 'Pending and failed uploads are limited to 64 MiB in total. Retry or cancel a file before sending another.'
    }), 'err');
  }

  trackUpload(context, uploader, name, size, retry, recording) {
    const {session, reply} = context;
    const tracked = session.track(uploader, context.topic.name, name,
      (view, topic, previous) => retry(view, {session, topic, reply, previous}), size, context.previous, recording);
    // A double click on Retry is not an error: the first one has taken over.
    const repeated = context.previous && !session.uploads.has(context.previous);
    if (!tracked && !session.closed && !repeated) {
      this.uploadBudgetError();
    }
    return tracked;
  }

  // sendMessage sends the message with an optional subscription to topic first.
  async sendMessage(msg, uploadCompletionPromise, uploader, context) {
    const topic = context ? context.topic : this.props.tinode.cacheGetTopic(this.state.topic);
    // A stale target can reject before the parent awaits the upload.
    uploadCompletionPromise?.catch(() => {});
    if (!topic || topic._deleted || topic._revoked || context?.session?.closed) {
      uploader?.finishUpload?.(true);
      return false;
    }
    const reply = context ? context.reply : this.state.reply;
    const forward = context ? null : this.props.forwardMessage;
    let head;
    if (!context && !msg && forward?.msg) {
      // We are forwarding a message.
      msg = forward.msg;
      head = forward.head;
    } else if (reply && reply.seq != null) {
      if (reply.editing) {
        if (msg == this.state.contentToEdit) {
          // Message unchanged.
          this.handleCancelReply();
          return;
        }
        // Editing an existing message.
        head = {replace: ':' + reply.seq};
      } else if (reply.content) {
        // Replying to a message in this topic.
        // Turn it into Drafty so we can make a quoted Drafty object later.
        head = {reply: '' + reply.seq};
        if (typeof msg == 'string') {
          msg = Drafty.parse(msg);
        }
        msg = Drafty.append(Drafty.sanitizeEntities(reply.content), msg);
      }
    }
    let saved;
    try {
      saved = await this.props.sendMessage(msg, uploadCompletionPromise, uploader, head, topic);
    } finally {
      uploader?.finishUpload?.(!saved);
    }
    if (saved && topic.name === this.state.topic && (reply || forward) && this.state.reply === reply && this.props.forwardMessage === forward) {
      this.handleCancelReply();
    }
    return saved;
  }

  // sendFileAttachment sends the file as Drafty message:
  // - if file is too large, upload it and send a s link.
  // - if file is small enough, just send it in-band.
  sendFileAttachment(file, context = this.attachmentContext()) {
    if (context.session.closed) return;
    // Server-provided limit reduced for base64 encoding and overhead.
    const maxInbandAttachmentSize = (this.props.tinode.getServerParam('maxMessageSize',
      MAX_INBAND_ATTACHMENT_SIZE) * 0.75 - 1024) | 0;

    if (TheCard.isFileSupported(file.type, file.name) || file.type == TheCard.contentType) {
      // This is a vCard file, try to convert and send as TheCard.
      if (this.sendTheCardAttachment(file, maxInbandAttachmentSize, context)) {
        // Successfully sent as TheCard.
        return;
      }
      // Sending as TheCard failed, fall through to sending as generic file attachment.
    }

    if (file.size > CHUNKED_MIN_SIZE && file.size <= this.props.tinode.getServerParam('maxChunkedFileSize', 0)) {
      this.transferFile(file, context);
    } else if (file.size > maxInbandAttachmentSize) {
      // Too large to send inband - uploading out of band and sending as a link.
      const uploader = this.props.tinode.getLargeFileHelper();
      if (!uploader) {
        this.props.onError(this.props.intl.formatMessage(messages.cannot_initiate_upload));
        return;
      }
      if (!this.trackUpload(context, uploader, file.name, file.size,
        (view, next) => view.sendFileAttachment(file, next))) return;
      const uploadCompletionPromise = uploadBlob(uploader, file);
      const msg = Drafty.attachFile(null, {
        mime: attachmentMime(file.type),
        filename: file.name,
        size: file.size,
        urlPromise: uploadCompletionPromise
      });
      // Pass data and the uploader to the TinodeWeb.
      this.sendMessage(msg, uploadCompletionPromise, uploader, context);
    } else {
      // Small enough to send inband.
      fileToBase64(file)
        .then(b64 => this.sendMessage(Drafty.attachFile(null, {
          mime: attachmentMime(b64.mime),
          data: b64.bits,
          filename: b64.name,
          size: file.size
        }), null, null, context))
        .catch(err => this.props.onError(err.message, 'err'));
    }
  }

  // Upload a large file in chunks. The message is sent when the upload is complete.
  async transferFile(file, {topic, reply}) {
    const manager = this.props.transfers;
    if (!manager || !topic || topic._deleted || topic._revoked) return;
    if (topic._new) {
      // The server accepts files for existing chats only.
      try {
        await topic.subscribe();
      } catch (err) {
        this.props.onError(err.message, 'err');
        return;
      }
    }
    manager.add(topic.name, file, reply?.content ? {seq: reply.seq, content: reply.content} : null);
    if (reply && this.state.reply === reply) {
      this.handleCancelReply();
    }
  }

  // Convert attached vCard to TheCard and send.
  sendTheCardAttachment(file, maxInbandAttachmentSize, context) {
    if (file.size > maxInbandAttachmentSize) {
      // Cannot convert to TheCard, send as a generic file attachment instead.
      return false;
    }

    if (file.type == TheCard.contentType) {
      // Already TheCard, no need to convert.
      this.sendMessage(Drafty.appendTheCard(null, file.object), null, null, context);
      return true;
    }

    importVCard(file)
      .then(card => {
        this.sendMessage(Drafty.appendTheCard(null, card), null, null, context);
      })
      .catch(err => {
        this.props.onError(this.props.intl.formatMessage(messages.cannot_parse_vcard, {error: err.message}), 'err');
      });
    return true;
  }

  // handleAttachFile method is called when [Attach file] button is clicked: launch attachment preview.
  handleAttachFile(file) {
    const maxExternAttachmentSize = Math.max(this.props.tinode.getServerParam('maxChunkedFileSize', 0),
      this.props.tinode.getServerParam('maxFileUploadSize', MAX_EXTERN_ATTACHMENT_SIZE));

    if (file.size > maxExternAttachmentSize) {
      // Too large.
      this.props.onError(this.props.intl.formatMessage(messages.file_attachment_too_large,
        {size: bytesToHumanSize(file.size), limit: bytesToHumanSize(maxExternAttachmentSize)}), 'err');
    } else {
      this.setState({
        docPreview: {
          file: file,
          name: file.name,
          size: file.size,
          type: file.type
        }
      });
    }
  }

  handleCallHangup(topic, seq) {
    this.props.onVideoCallClosed();
    this.setState({
      rtcPanel: null
    });
    this.props.onCallHangup(topic, seq);
  }

  handleCallPanelToggle() {
    this.setState({minimizedCallPanel: !this.state.minimizedCallPanel});
  }

  // sendImageAttachment sends the image bits as Drafty message.
  sendImageAttachment(caption, blob, image = this.state.imagePreview, context = this.attachmentContext()) {
    if (context.session.closed) return;
    const {mime, width, height, filename: fname} = image;

    // Server-provided limit reduced for base64 encoding and overhead.
    const maxInbandAttachmentSize = (this.props.tinode.getServerParam('maxMessageSize',
      MAX_INBAND_ATTACHMENT_SIZE) * 0.75 - 1024) | 0;

    if (blob.size > maxInbandAttachmentSize) {
      // Too large to send inband - uploading out of band and sending as a link.
      const uploader = this.props.tinode.getLargeFileHelper();
      if (!uploader) {
        this.props.onError(this.props.intl.formatMessage(messages.cannot_initiate_upload));
        return;
      }
      if (!this.trackUpload(context, uploader, fname, blob.size,
        (view, next) => view.sendImageAttachment(caption, blob, image, next))) return;
      const uploadCompletionPromise = uploadBlob(uploader, blob);
      uploadCompletionPromise.catch(() => {}); // Preview processing may finish after the request.

      // Make small preview to show while uploading.
      imageScaled(blob, IMAGE_PREVIEW_DIM, IMAGE_PREVIEW_DIM, -1, false)
        // Convert tiny image into base64 for serialization and previewing.
        .then(scaled => blobToBase64(scaled.blob))
        .then(b64 => {
          let msg = Drafty.insertImage(null, 0, {
            mime: mime,
            _tempPreview: b64.bits, // This preview will not be serialized.
            bits: b64.bits, // Image thumbnail.
            width: width,
            height: height,
            filename: fname,
            size: blob.size,
            urlPromise: uploadCompletionPromise
          });
          if (caption) {
            msg = Drafty.appendLineBreak(msg);
            msg = Drafty.append(msg, Drafty.parse(caption));
          }
          // Pass data and the uploader to the TinodeWeb.
          this.sendMessage(msg, uploadCompletionPromise, uploader, context);
        })
        .catch(err => {
          uploader.finishUpload(true);
          this.props.onError(err, 'err');
        });
      return;
    }

    // Send the image inband if it's not too big. The image has been scaled already
    // in image preview.
    blobToBase64(blob)
      .then(b64 => {
        let msg = Drafty.insertImage(null, 0, {
          mime: b64.mime,
          bits: b64.bits,
          width: width,
          height: height,
          filename: fname,
          size: blob.size
        });
        if (caption) {
          msg = Drafty.appendLineBreak(msg);
          msg = Drafty.append(msg, Drafty.parse(caption));
        }
        this.sendMessage(msg, null, null, context);
      });
  }

  // sendVideoAttachment sends the video bits as Drafty message.
  sendVideoAttachment(caption, videoBlob, previewBlob, params, context = this.attachmentContext()) {
    if (context.session.closed) return;
    const width = params.width;
    const height = params.height;

    // Server-provided limit reduced for base64 encoding and overhead.
    const maxInbandAttachmentSize = (this.props.tinode.getServerParam('maxMessageSize',
      MAX_INBAND_ATTACHMENT_SIZE) * 0.75 - 1024) | 0;

    const uploads = [];
    let uploader;
    if ((videoBlob.size + previewBlob.size) > maxInbandAttachmentSize) {
      // One or both are too large to send inband. Uploading out of band and sending as a link.
      uploader = this.props.tinode.getLargeFileHelper();
      if (!uploader) {
        this.props.onError(this.props.intl.formatMessage(messages.cannot_initiate_upload));
        return;
      }

      if (!this.trackUpload(context, uploader, params.name, videoBlob.size + previewBlob.size,
        (view, next) => view.sendVideoAttachment(caption, videoBlob, previewBlob, params, next))) return;
      uploads[0] = videoBlob.size > maxInbandAttachmentSize * 0.675 ? uploadBlob(uploader, videoBlob) : null;
      uploads[1] = previewBlob.size > maxInbandAttachmentSize * 0.275 ? uploadBlob(uploader, previewBlob) : null;
    }

    if (uploads.length == 0) {
      // Both video and preview are small enough to send inband.
      Promise.all([blobToBase64(videoBlob), blobToBase64(previewBlob)])
        .then(b64s => {
          const [v64, i64] = b64s;
          let msg = Drafty.insertVideo(null, 0, {
            mime: v64.mime,
            bits: v64.bits,
            preview: i64.bits,
            premime: i64.mime,
            width: width,
            height: height,
            duration: params.duration,
            filename: params.name,
            size: videoBlob.size
          });
          if (caption) {
            msg = Drafty.appendLineBreak(msg);
            msg = Drafty.append(msg, Drafty.parse(caption));
          }
          this.sendMessage(msg, null, null, context);
      });
      return;
    }

    const uploadCompletionPromise = Promise.all(uploads);
    uploadCompletionPromise.catch(() => {});

    const b64conv = [];
    // Small video converted to base64.
    b64conv[0] = uploads[0] ? null : blobToBase64(videoBlob);
    // Full-size preview fits inline.
    b64conv[1] = uploads[1] ? null : imageScaled(previewBlob, MAX_IMAGE_DIM, MAX_IMAGE_DIM, -1, false)
      .then(scaled => blobToBase64(scaled.blob));
    // Small preview to show while uploading.
    b64conv[2] = imageScaled(previewBlob, VIDEO_PREVIEW_DIM, VIDEO_PREVIEW_DIM, -1, false)
      .then(scaled => blobToBase64(scaled.blob));
    // Convert tiny image into base64 for serialization and previewing.
    Promise.all(b64conv)
      .then(b64s => {
        const [video, img, preview] = b64s;
        let msg = Drafty.insertVideo(null, 0, {
          mime: params.mime,
          bits: video ? video.bits : null,
          _tempPreview: preview.bits,
          preview: img ? img.bits : preview.bits,
          premime: img ? img.mime : preview.mime,
          width: width,
          height: height,
          duration: params.duration,
          filename: params.name,
          size: videoBlob.size,
          urlPromise: uploadCompletionPromise
        });

        if (caption) {
          msg = Drafty.appendLineBreak(msg);
          msg = Drafty.append(msg, Drafty.parse(caption));
        }
        // Pass data and the uploader to the TinodeWeb.
        this.sendMessage(msg, uploadCompletionPromise, uploader, context);
      })
      .catch(err => {
        uploader.finishUpload(true);
        this.props.onError(err.message, 'err');
      });
  }

  // handleAttachImageOrVideo method is called when [Attach image or video] button is clicked: launch image or video preview.
  handleAttachImageOrVideo(file) {
    const maxExternAttachmentSize = this.props.tinode.getServerParam('maxFileUploadSize', MAX_EXTERN_ATTACHMENT_SIZE);

    if (file.type.startsWith('video/')) {
      this.setState({videoPreview: {
        url: URL.createObjectURL(file),
        blob: file,
        filename: file.name,
        size: file.size,
        mime: file.type
      }});
      return;
    }

    const topic = this.state.topic;
    // Get image dimensions and size, optionally scale it down.
    imageScaled(file, MAX_IMAGE_DIM, MAX_IMAGE_DIM, maxExternAttachmentSize, false)
      .then(scaled => {
        if (topic !== this.state.topic) return;
        this.setState({imagePreview: {
          url: URL.createObjectURL(scaled.blob),
          blob: scaled.blob,
          filename: scaled.name,
          width: scaled.width,
          height: scaled.height,
          size: scaled.blob.size,
          mime: scaled.mime
        }});
      }).catch(err => {
        this.props.onError(err.message, 'err');
      });
  }

  // handleFileDrop is called when the user drags & drops a file upon the message view.
  handleFileDrop(files) {
    if (!files || files.length == 0) {
      return;
    }
    const file = files[0];
    if (file.type && file.type.startsWith('image/')) {
      this.handleAttachImageOrVideo(file);
    } else {
      this.handleAttachFile(file);
    }
  }

  // sendAudioAttachment sends audio bits inband as Drafty message (no preview).
  sendAudioAttachment(url, preview, duration, context = this.attachmentContext()) {
    if (context.session.closed) return;
    (url instanceof Blob ? Promise.resolve(url) : fetch(url).then(result => result.blob()))
      .then(blob => {
        // Server-provided limit reduced for base64 encoding and overhead.
        const maxInbandAttachmentSize = this.props.tinode.getServerParam('maxMessageSize', MAX_INBAND_ATTACHMENT_SIZE) * 0.75 - 1024;
        if (blob.size > maxInbandAttachmentSize) {
          // Too large to send inband - uploading out of band and sending as a link.
          const uploader = this.props.tinode.getLargeFileHelper();
          if (!uploader) {
            this.props.onError(this.props.intl.formatMessage(messages.cannot_initiate_upload));
            return;
          }
          if (!this.trackUpload(context, uploader, '', blob.size,
            (view, next) => view.sendAudioAttachment(blob, preview, duration, next), true)) return;
          const uploadCompletionPromise = uploadBlob(uploader, blob);
          const msg = Drafty.appendAudio(null, {
            mime: blob.type,
            size: blob.size,
            duration: duration,
            preview: preview,
            urlPromise: uploadCompletionPromise
          });
          // Pass data and the uploader to the TinodeWeb.
          this.sendMessage(msg, uploadCompletionPromise, uploader, context);
        } else {
          // Small enough to send inband.
          blobToBase64(blob)
            .then(b64 => {
              this.sendMessage(Drafty.appendAudio(null, {
                mime: b64.mime,
                bits: b64.bits,
                size: blob.size,
                duration: duration,
                preview: preview,
              }), null, null, context);
            })
        }
      })
      .catch(err => {this.props.onError(err.message, 'err')});;
  }

  handleCancelUpload(seq, uploader) {
    const topic = this.props.tinode.getTopic(this.state.topic);
    const found = topic.findMessage(seq);
    if (found) {
      found._cancelled = true;
    }
    uploader.cancel();
  }

  // seq: seq ID of the source message
  // context: message content.
  // senderId: UID of the sender of the source message.
  // senderName: full name of the sender of the original message.
  handlePickReply(seq, content, senderId, senderName) {
    if (!seq || !content) {
      this.setState({reply: null});
      return;
    }

    content = typeof content == 'string' ? Drafty.init(content) : content;
    if (Drafty.isValid(content)) {
      content = Drafty.replyContent(content, QUOTED_REPLY_LENGTH);
    } else {
      // /!\ invalid content.
      content = Drafty.append(Drafty.init('\u26A0 '),
        Drafty.wrapInto(this.props.intl.formatMessage(messages.invalid_content), 'EM'));
    }

    this.setState({
      reply: {
        content: Drafty.quote(senderName, senderId, content),
        seq: seq
      }
    });
    this.props.onCancelForwardMessage();
  }

  // seq: seq ID of the message to edit.
  // context: message content.
  handleEditMessage(seq, content) {
    if (!seq || !content) {
      this.setState({reply: null});
      return;
    }

    content = typeof content == 'string' ? Drafty.init(content) : content;
    const editable = Drafty.toMarkdown(content);
    if (Drafty.isValid(content)) {
      content = Drafty.replyContent(content, EDIT_PREVIEW_LENGTH);
    } else {
      // /!\ invalid content.
      content = Drafty.append(Drafty.init('\u26A0 '),
        Drafty.wrapInto(this.props.intl.formatMessage(messages.invalid_content), 'EM'));
    }

    this.setState({
      reply: {
        content: Drafty.quote(this.props.intl.formatMessage(messages.editing_message), null, content),
        seq: seq,
        editing: true
      },
      contentToEdit: editable
    });
    this.props.onCancelForwardMessage();
  }


  handleCancelReply() {
    this.setState({reply: null, contentToEdit: null});
    this.props.onCancelForwardMessage();
  }

  async handleQuoteClick(replyToSeq) {
    const sync = this.props.sync;
    const topic = sync?.current;
    if (!topic || topic.name !== this.state.topic || topic._revoked || topic._readDisabled) {
      return;
    }
    const jump = this.pendingJump = {};
    this.cancelReads();
    const ref = this.getOrCreateMessageRef(replyToSeq);
    if (!ref.current) {
      await sync.locate(topic, Number(replyToSeq));
    }
    if (this.pendingJump !== jump) {
      return;
    }
    // Wait for the new rows' refs, then jump instantly without sampling
    // intermediate scroll positions or following a stale ref in another chat.
    this.forceUpdate(() => this.list.current?.jump(Number(replyToSeq), 'center', () => {
      if (this.pendingJump !== jump) {
        return;
      }
      this.pendingJump = null;
      if (topic !== sync.current || topic._revoked || topic._readDisabled) {
        return;
      }
      const row = ref.current;
      if (row) {
        row.classList.add('flash');
        setTimeout(() => row.classList.remove('flash'), 1000);
      } else {
        this.props.onError(this.props.intl.formatMessage({
          id: 'message_not_found', defaultMessage: 'message not found', description: 'Pinned message is not found'
        }), 'warn');
      }
      this.updateReads();
    }));
  }

  handleUnpinMessage(seq) {
    const topic = this.props.tinode.getTopic(this.state.topic);
    topic.pinMessage(seq, false);
  }

  isDragEnabled() {
    return this.state.isWriter && !this.state.unconfirmed && !this.props.forwardMessage && !this.state.peerMessagingDisabled;
  }

  handleDragStart(e) {
    e.preventDefault();
    e.stopPropagation();
    e.dataTransfer.clearData();
  }

  handleDragIn(e) {
    e.preventDefault();
    e.stopPropagation();
    this.dragCounter++;
    if (e.dataTransfer.items && e.dataTransfer.items.length > 0) {
      this.setState({dragging: true});
    }
  }

  handleDragOut(e) {
    e.preventDefault();
    e.stopPropagation();
    this.dragCounter--;
    if (this.dragCounter <= 0) {
      this.setState({dragging: false});
    }
  }

  handleDrag(e) {
    e.preventDefault();
    e.stopPropagation();
  }

  handleDrop(e) {
    e.preventDefault();
    e.stopPropagation();
    this.setState({dragging: false});
    if (this.isDragEnabled() && e.dataTransfer.files && e.dataTransfer.files.length > 0) {
      this.handleFileDrop(e.dataTransfer.files);
      this.dragCounter = 0;
    }
  }

  render() {
    const {formatMessage} = this.props.intl;

    // P2P call is an overlay, not a separate component because it cannot be
    // re-mounted between full screen/minimized.
    const overlay = this.state.rtcPanel &&
        <Suspense fallback={<div><FormattedMessage id="loading_note" defaultMessage="Loading..."
            description="Message shown when component is loading"/></div>}>
          <CallPanel
            topic={this.state.topic}
            seq={this.props.callSeq}
            callState={this.props.callState}
            callAudioOnly={this.props.callAudioOnly}
            tinode={this.props.tinode}
            title={this.state.title}
            avatar={this.state.avatar || true}
            minimized={this.state.minimizedCallPanel}
            onError={this.props.onError}
            onHangup={this.handleCallHangup}
            onToggleMinimize={this.handleCallPanelToggle}
            onInvite={this.props.onCallInvite}
            onSendOffer={this.props.onCallSendOffer}
            onIceCandidate={this.props.onCallIceCandidate}
            onSendAnswer={this.props.onCallSendAnswer} />
        </Suspense>;

    let component;
    if (!this.state.topic) {
      component = <LogoView
          signedIn={!!this.props.myUserId}
          serverVersion={this.props.serverVersion}
          serverAddress={this.props.serverAddress} />;

    } else {
      let component2;
      const target = this.attachmentContext();
      if (this.state.imagePreview) {
        // Preview image before sending.
        component2 = (
          <Suspense fallback={<div><FormattedMessage id="loading_note" defaultMessage="Loading..."
            description="Message shown when component is loading"/></div>}>
            <ImagePreview
              content={this.state.imagePreview}
              tinode={this.props.tinode}
              reply={this.state.reply}
              onCancelReply={this.handleCancelReply}
              onClose={this.handleClosePreview}
              onSendMessage={(caption, blob) => this.sendImageAttachment(caption, blob, this.state.imagePreview, target)} />
          </Suspense>
        );
      } else if (this.state.videoPreview) {
          // Preview video.
        component2 = <Suspense fallback={<div><FormattedMessage id="loading_note" defaultMessage="Loading..."
            description="Message shown when component is loading"/></div>}>
            <VideoPreview
              content={this.state.videoPreview}
              tinode={this.props.tinode}
              reply={this.state.reply}
              onError={this.props.onError}
              onCancelReply={this.handleCancelReply}
              onClose={this.handleClosePreview}
              onSendMessage={(...args) => this.sendVideoAttachment(...args, target)} />
          </Suspense>;

      } else if (this.state.imagePostview) {
        // Expand received image.
        component2 = <Suspense fallback={<div><FormattedMessage id="loading_note" defaultMessage="Loading..."
            description="Message shown when component is loading"/></div>}>
            <ImagePreview
              content={this.state.imagePostview}
              onClose={this.handleClosePreview} />
          </Suspense>;

      } else if (this.state.videoPostview) {
        // Play received video.
        component2 = <Suspense fallback={<div><FormattedMessage id="loading_note" defaultMessage="Loading..."
            description="Message shown when component is loading"/></div>}>
            <VideoPreview
              content={this.state.videoPostview}
              tinode={this.props.tinode}
              onError={this.props.onError}
              onClose={this.handleClosePreview} />
          </Suspense>;

      } else if (this.state.docPreview) {
        // Preview attachment before sending.
        if (TheCard.isFileSupported(this.state.docPreview.type, this.state.docPreview.name) ||
            this.state.docPreview.type == TheCard.contentType) {
          component2 = <Suspense fallback={<div><FormattedMessage id="loading_note" defaultMessage="Loading..."
            description="Message shown when component is loading"/></div>}>
            <TheCardPreview
              content={this.state.docPreview}
              tinode={this.props.tinode}
              reply={this.state.reply}
              onCancelReply={this.handleCancelReply}
              onClose={this.handleClosePreview}
              onSendMessage={this.sendFileAttachment} />
          </Suspense>;
        } else {
          component2 = <Suspense fallback={<div><FormattedMessage id="loading_note" defaultMessage="Loading..."
              description="Message shown when component is loading"/></div>}>
              <DocPreview
                content={this.state.docPreview}
                tinode={this.props.tinode}
                reply={this.state.reply}
                onCancelReply={this.handleCancelReply}
                onClose={this.handleClosePreview}
                onSendMessage={this.sendFileAttachment} />
            </Suspense>;
        }
      } else {
        const topic = this.props.tinode.getTopic(this.state.topic);
        const isChannel = topic.isChannelType() || topic.chan;
        const groupTopic = topic.isGroupType() && !isChannel;
        const icon_badges = [];
        if (topic.trusted) {
          if (topic.trusted.verified) {
            icon_badges.push({icon: 'verified', color: 'gray'});
          }
          if (topic.trusted.staff) {
            icon_badges.push({icon: 'staff', color: 'gray'});
          }
          if (topic.trusted.danger) {
            icon_badges.push({icon: 'dangerous', color: 'gray'});
          }
        }

        const pinnedMessages = [];
        this.state.pins.forEach(seq => pinnedMessages.push(topic.displayMessage(seq)));

        const win = this.props.sync?.windows.get(topic.name);
        const items = [];
        let prevDate;
        const addNode = node => items.push({key: node.key, node});
        const renderMessage = (msg, prev, next) => {
          const day = msg.ts?.toDateString?.() || new Date(msg.ts).toDateString();
          if (prevDate !== day) {
            addNode(<MetaMessage date={relativeDateFormat(msg.ts, this.props.intl.locale)}
              locale={this.props.intl.locale} key={'date-' + msg.seq} />);
            prevDate = day;
          }
          if (win?.divider === msg.seq) {
            addNode(<li className="unread-divider" data-testid="unread-divider" key="unread">
              <FormattedMessage id="unread_divider" defaultMessage="Unread messages" />
            </li>);
          }
          items.push({key: msg.seq, msg, prev, next});
        };
        const draw = ({msg, prev, next}) => {
          const previousFrom = prev ? (prev.from || 'chan') : null;
          let nextFrom = next ? (next.from || 'chan') : null;

          let sequence = 'single';
          let thisFrom = msg.from || 'chan';
          if (thisFrom == previousFrom) {
            if (thisFrom == nextFrom) {
              sequence = 'middle';
            } else {
              sequence = 'last';
            }
          } else if (thisFrom == nextFrom) {
            sequence = 'first';
          }

          const isReply = !(thisFrom == this.props.myUserId);
          const deliveryStatus = topic.msgStatus(msg, true);

          let userFrom = thisFrom, userName, userAvatar;
          const user = topic.userDesc(thisFrom)?.public ||
            topic.subscriber(thisFrom)?.public || this.props.tinode.cacheGetTopic(thisFrom)?.public;
          if (user) {
            userName = user.fn;
            userAvatar = makeImageUrl(user.photo);
          }

          // Ref for this chat message.
          const ref = this.getOrCreateMessageRef(msg.seq);
          let replyToSeq = msg.head ? parseInt(msg.head.reply) : null;
          if (!replyToSeq || isNaN(replyToSeq)) {
            replyToSeq = null;
          }

          return (
            <ChatMessage
              tinode={this.props.tinode}
              topic={this.state.topic}
              content={msg.content}
              mimeType={msg.head && msg.head.mime}
              replyToSeq={replyToSeq}
              edited={msg.head && !msg.head.webrtc && msg.head.replace}
              timestamp={msg.ts}
              response={isReply}
              seq={msg.seq}
              isGroup={groupTopic}
              isChan={this.state.channel}
              userFrom={userFrom}
              userName={userName}
              userAvatar={userAvatar}
              sequence={sequence}
              received={deliveryStatus}
              cmid={msg.head?.['x-im-cmid']}
              reupload={msg._reupload}
              throttled={msg._throttled}
              retry={msg._retry}
              discard={msg._discard}
              uploader={msg._uploader}
              userIsWriter={this.state.isWriter}
              userIsAdmin={this.state.isAdmin}
              pinned={this.state.pins.includes(msg.seq)}
              viewportWidth={this.props.viewportWidth}  // Used by `formatter`.
              showContextMenu={topic._revoked ? null : this.handleShowMessageContextMenu}
              onExpandMedia={this.handleExpandMedia}
              onFormResponse={this.handleFormResponse}
              onCancelUpload={this.handleCancelUpload}
              pickReply={this.handlePickReply}
              editMessage={this.handleEditMessage}
              onQuoteClick={this.handleQuoteClick}
              onAcceptCall={this.props.onAcceptCall}
              onError={this.props.onError}
              ref={ref}
              key={msg.seq} />
          );
        };

        if (win?.preview && win.preview.low < win.start) {
          const {low, hi} = win.preview;
          if (low > 1) {
            addNode(
              <li className="sync-alert" key="preview-older">
                <button type="button" disabled={win.state !== 'idle'} onClick={() => this.handleQuoteClick(low - 1)}>
                  <FormattedMessage id="load_older" defaultMessage="Load earlier messages" />
                </button>
              </li>);
          }
          topic.messages(renderMessage, low, Math.min(hi, win.start));
          if (hi < win.start) {
            addNode(
              <li className="sync-alert" data-testid="history-gap" key="preview-gap">
                <FormattedMessage id="history_gap" defaultMessage="Some messages between these pages are not loaded." />
                <button type="button" disabled={win.state !== 'idle'}
                  onClick={() => this.props.sync.request(topic, false, 100)}>
                  <FormattedMessage id="load_older" defaultMessage="Load earlier messages" />
                </button>
              </li>);
            prevDate = null;
          }
        }
        topic.messages(renderMessage, win?.start ?? undefined);

        let lastSeen = null;
        if (isChannel) {
          if (topic.subcnt) {
            lastSeen = formatMessage(messages.subscriber_count, {count: topic.subcnt});
          }
        } else {
          const cont = this.props.tinode.getMeTopic().getContact(this.state.topic);
          if (cont) {
            if (Tinode.isP2PTopicName(cont.topic)) {
              if (cont.online) {
                lastSeen = formatMessage(messages.online_now);
              } else if (cont.seen) {
                lastSeen = formatMessage(messages.last_seen,
                  {timestamp: shortDateFormat(cont.seen.when, this.props.intl.locale)});
                // TODO: also handle user agent in c.seen.ua
              }
            } else if (Tinode.isGroupTopicName(cont.topic)) {
              lastSeen = formatMessage(messages.member_count, {count: memberCount(topic, this.props.myUserId)});
            }
          }
        }
        const avatar = this.state.avatar || true;
        const online = this.state.deleted || topic.isSelfType() ? null :
          this.props.online ? 'online' + (this.state.typingIndicator ? ' typing' : '') : 'offline';

        const titleClass = 'panel-title' + (this.state.deleted ? ' deleted' : '');
        const chatClass = [this.props.colorSchema == 'dark' && 'dark', !this.props.wallpaper && 'plain'].filter(Boolean).join(' ');

        const syncError = win?.state === 'error' || this.props.sync?.meError;
        let messagesComponent = (
          <>
            {topic._revoked ?
              <div role="alert" className="sync-alert" data-testid="topic-revoked">
                <FormattedMessage id="topic_revoked" defaultMessage="You are no longer in this conversation" />
                <button type="button" data-testid="topic-rejoin" onClick={() => this.props.sync.reopen(topic)}>
                  <FormattedMessage id="topic_rejoin" defaultMessage="Rejoin" />
                </button>
              </div> : topic._readDisabled ?
              <div role="status" className="sync-alert" data-testid="read-disabled">
                <FormattedMessage id="read_disabled" defaultMessage="You have disabled reading" />
                <button type="button" onClick={() => {
                  const attach = topic.isSubscribed() ? Promise.resolve() : topic.subscribe();
                  attach.then(() => topic.updateMode(null, '+R')).catch(err => this.props.onError(err.message, 'err'));
                }}>
                  <FormattedMessage id="read_restore" defaultMessage="Enable reading" />
                </button>
              </div> : syncError ?
              <div role="alert" className="sync-alert">
                <FormattedMessage id="sync_error" defaultMessage="Could not sync messages" />
                <button type="button" onClick={() => this.props.sync.reconcile()}>
                  <FormattedMessage id="outbox_retry" defaultMessage="Retry" />
                </button>
              </div> : null}
            {win?.olderUnread ?
              <div className="sync-alert" data-testid="history-older-hint">
                <FormattedMessage id="older_unread" defaultMessage="Scroll up to load earlier unread messages" />
                <button type="button" data-testid="load-older" disabled={win.state !== 'idle'}
                  onClick={() => this.props.sync.request(topic, false, win.start > 2201 ? 1000 : 100)}>
                  <FormattedMessage id="load_older" defaultMessage="Load earlier messages" />
                </button>
              </div> : null}
            <div id="messages-container" className={chatClass}>
              <button id="go-to-latest" data-testid="jump-latest"
                aria-label={formatMessage({id: 'jump_latest', defaultMessage: 'Jump to latest'})}
                title={formatMessage({id: 'jump_latest', defaultMessage: 'Jump to latest'})}
                className={'action-button' + (this.state.showGoToLastButton || this.state.newMessages ? '' : ' hidden')}
                onClick={this.goToLatestMessage}>
                <i className="material-icons">arrow_downward</i>
                {this.state.newMessages > 0 && <span className="new-count" data-testid="new-message-count">
                  {this.state.newMessages}
                </span>}
              </button>
              <div id="messages-panel" tabIndex={0} ref={this.handleScrollReference} data-testid="msg-list"
                data-synced-to={win?.syncedTo || 0} data-sync-state={syncError ? 'error' : win?.state || 'idle'}>
                <MessageWindow key={topic.instance || topic.name}
                  position={this.previewPosition?.topic === topic.name ? this.previewPosition : null}
                  onDetach={position => {
                    this.previewPosition = this.state.topic === topic.name ? {...position, topic: topic.name} : null;
                  }}
                  onScroll={this.handleScrollEvent} ref={this.list} items={items} high={topic.seq}
                  className={groupTopic ? 'chat-box group' : 'chat-box'} draw={draw} onLayout={this.updateReads}
                  onJump={this.handleQuoteClick} searchLabel={formatMessage({
                    id: 'search_loaded_messages', defaultMessage: 'Search loaded messages'
                  })} />
              </div>
              {!topic._revoked && (topic._readDisabled || !this.state.isReader) ?
              <div id="write-only-background">
                {this.state.readingBlocked ?
                <div id="write-only-note">
                  <FormattedMessage id="messages_not_readable" defaultMessage="no access to messages"
                    description="Message shown in topic without the read access" />
                </div>
                : null }
              </div>
              : null }
            </div>
            {this.state.peerMessagingDisabled && !this.state.unconfirmed ?
              <div id="peer-messaging-disabled-note">
                <i className="material-icons secondary">block</i> <FormattedMessage
                  id="peers_messaging_disabled" defaultMessage="Peer's messaging is disabled."
                  description="Shown when the p2p peer's messaging is disabled" /> <a href="#"
                    onClick={this.handleEnablePeer}><FormattedMessage id="enable_peers_messaging"
                    defaultMessage="Enable" description="Call to action to enable peer's messaging" /></a>.
              </div> : null}
            {this.props.uploadFailures?.map((failure, i) => failure.topic === topic.name && !topic._revoked &&
              <div role="alert" className="sync-alert" key={i}>
                <span>{failure.name} {failure.retry ?
                  <FormattedMessage id="upload_failed_retry" defaultMessage="Upload failed. Check your connection and retry." /> :
                  <FormattedMessage id="upload_reselect" defaultMessage="Upload interrupted. Select the file again after reload." />}
                </span>
                {failure.retry && <button type="button" data-testid="upload-retry"
                  disabled={!this.state.isWriter || !this.props.connected}
                  onClick={() => {
                    this.props.composer.retry(failure, this);
                  }}>
                  <FormattedMessage id="outbox_retry" defaultMessage="Retry" />
                </button>}
                <button type="button" data-testid="upload-cancel" onClick={() => this.props.composer.remove(failure)}>
                  <FormattedMessage id="button_cancel" defaultMessage="Cancel" description="Button [Cancel]" />
                </button>
              </div>)}
            {!topic._revoked && this.props.transfers ?
              <TransferList manager={this.props.transfers} entries={this.props.transferList} topic={topic.name} /> : null}
            {this.state.unconfirmed ?
              <Invitation onAction={this.handleNewChatAcceptance} />
              :
              <SendMessage
                tinode={this.props.tinode}
                topicName={this.state.topic}
                composer={this.props.composer}
                noInput={!!this.props.forwardMessage}
                disabled={topic._revoked || topic._readDisabled || !this.state.isWriter || this.state.deleted}
                reply={this.state.reply}
                initMessage={this.state.contentToEdit}
                sendOnEnter={this.props.sendOnEnter}
                onKeyPress={this.sendKeyPress}
                onRecordingProgress={this.sendKeyPress}
                onSendMessage={this.sendMessage}
                onAttachFile={this.props.forwardMessage ? null : this.handleAttachFile}
                onAttachImage={this.props.forwardMessage ? null : this.handleAttachImageOrVideo}
                onUploadBudget={this.uploadBudgetError}
                onAttachAudio={this.props.forwardMessage ? null : this.sendAudioAttachment}
                onError={this.props.onError}
                onQuoteClick={this.handleQuoteClick}
                onCancelReply={this.handleCancelReply} />}
          </>
        );

        component2 = (
          <>
            <div id="topic-caption-panel" className="caption-panel">
              {this.props.displayMobile ?
                <a aria-label={iconLabel('back')} href="#" id="hide-message-view" onClick={(e) => {e.preventDefault(); this.leave(this.state.topic); this.props.onHideMessagesView();}}>
                  <i className="material-icons">arrow_back</i>
                </a>
                :
                null}
              <div className="avatar-box">
                <LetterTile
                  authorizeURL={this.props.tinode.authorizeURL}
                  avatar={avatar}
                  topic={this.state.topic}
                  title={this.state.title}
                  deleted={this.state.deleted} />
                {!isChannel ? <span className={online} /> : null}
              </div>
              <div id="topic-title-group">
                <div id="topic-title" className={titleClass}>{
                  this.state.title ||
                  <i><FormattedMessage id="unnamed_topic" defaultMessage="Unnamed"
                    description="Title shown when the topic has no name" /></i>
                }<ContactBadges badges={icon_badges} /></div>
                <div id="topic-last-seen">{lastSeen}</div>
              </div>
              <div style={{marginLeft: 'auto'}}/>
              {!this.props.displayMobile && this.state.pins.length > 0 ?
                <PinnedMessages
                  tinode={this.props.tinode}
                  pins={this.state.pins}
                  messages={pinnedMessages}
                  selected={this.state.selectedPin}
                  isAdmin={this.state.isAdmin}
                  setSelected={index => this.setState({selectedPin: index})}
                  onSelected={this.handleQuoteClick}
                  onCancel={this.handleUnpinMessage} />
                : null}
              {groupTopic ?
                <GroupSubs
                  tinode={this.props.tinode}
                  subscribers={this.state.onlineSubs} /> :
                null
              }
              <div>
                <a aria-label={iconLabel('chatMenu')} href="#" onClick={this.handleContextClick}>
                  <i className="material-icons">more_vert</i>
                </a>
              </div>
            </div>
            {this.props.displayMobile ?
              <>
                {this.state.pins.length > 0 ?
                  <PinnedMessages
                    tinode={this.props.tinode}
                    pins={this.state.pins}
                    messages={pinnedMessages}
                    selected={this.state.selectedPin}
                    isAdmin={this.state.isAdmin}
                    setSelected={index => this.setState({selectedPin: index})}
                    onSelected={this.handleQuoteClick}
                    onCancel={this.handleUnpinMessage} />
                    : null
                }
                <ErrorPanel
                  level={this.props.errorLevel}
                  text={this.props.errorText}
                  action={this.props.errorAction}
                  actionText={this.props.errorActionText}
                  onClearError={this.props.onError} />
              </>
              : null}
            <LoadSpinner show={this.state.fetchingMessages} />
            {messagesComponent}
            {this.state.dragging && this.isDragEnabled() ?
              <div className="drag-n-drop">{formatMessage(messages.drag_file)}</div>
            : null}
          </>
        );
      }
      component = <div id="topic-view" ref={this.mountDnDEvents}>{component2}{overlay}</div>
    }
    return component;
  }
};

export default injectIntl(MessagesView);
