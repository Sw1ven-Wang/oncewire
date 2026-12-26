import React from 'react';
import { FormattedMessage } from 'react-intl';

export default class LoadSpinner extends React.PureComponent {
  render() {
    const className = 'load-spinner-box' + (this.props.large ? ' large' : '')
      + (this.props.clear ? ' clear' : '') + (this.props.centered ? ' centered' : '');
    return (this.props.show ?
      <div className={className} role="status">
        <div className="loader-spinner" />
        {!this.props.centered && <span><FormattedMessage id="loading_note" defaultMessage="Loading..." description="Message shown when component is loading" /></span>}
      </div> : null);
  }
}
