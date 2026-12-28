import { iconLabel } from '../lib/icon-label.js';
import React from 'react';
import { flushSync } from 'react-dom';
import { RowLayout } from '../lib/row-layout.js';

const FOLLOW_DISTANCE = 80;

function rowText({msg}) {
  const content = msg?.content;
  if (typeof content === 'string') return content;
  return [content?.txt, ...(content?.ent || []).map(entity => entity.data?.name)].filter(Boolean).join(' ');
}

// The scroll container stays mounted. Only the rows between two spacers
// change, so the existing keyboard, selection and actual-visibility checks
// operate on normal list elements. Short conversations retain native find.
export default class MessageWindow extends React.Component {
  root = React.createRef();
  sizes = this.props.position?.sizes || new Map();
  anchor = this.props.position?.anchor;
  observed = new Set();
  selected = new Set();
  state = {search: false};
  search = React.createRef();
  following = this.props.position?.following ?? true;

  componentDidMount() {
    this.panel = this.root.current.parentElement;
    this.observer = new ResizeObserver(() => this.adjust());
    this.observer.observe(this.panel);
    this.observer.observe(this.root.current);
    this.panel.addEventListener('scroll', this.scroll);
    document.addEventListener('keydown', this.handleKey, true);
    this.panel.addEventListener('copy', this.copy);
    this.commit();
  }

  // A render can land after the panel has scrolled but before its scroll event.
  // Adopt the new position first, or commit() would pull the reader back.
  getSnapshotBeforeUpdate() {
    if (this.panel && !this.target && this.panel.scrollTop !== this.top && !this.resized()) {
      // A long drag can put every mounted row outside the viewport.
      // Leave scrollTop untouched until scroll() locates the new range.
      if (!this.track()) this.anchor = null;
    }
    return null;
  }

  componentDidUpdate() {
    this.commit();
  }

  componentWillUnmount() {
    this.props.onDetach?.({following: this.following, anchor: this.anchor, sizes: this.sizes});
    this.observer.disconnect();
    this.panel.removeEventListener('scroll', this.scroll);
    document.removeEventListener('keydown', this.handleKey, true);
    this.panel.removeEventListener('copy', this.copy);
  }

  // Native browser find cannot see unmounted rows. Search all loaded
  // messages and reuse the same jump path as quotes and pins.
  handleKey = event => {
    if (event.key === 'Escape' && (this.state.search || this.selected.size)) {
      event.stopPropagation();
      this.selected.clear();
      this.setState({search: false});
      this.panel.focus({preventScroll: true});
    } else if (this.layout && (event.metaKey || event.ctrlKey) && event.key?.toLowerCase() === 'f' &&
        (!event.target.closest?.('input,textarea,[contenteditable]') || event.target === this.search.current)) {
      event.preventDefault();
      this.setState({search: true}, () => this.search.current?.select());
    }
  };

  find = event => {
    if (event.key !== 'Enter') return;
    event.preventDefault();
    const query = event.target.value.trim().toLocaleLowerCase();
    const matches = query && this.props.items.filter(item => item.msg && rowText(item).toLocaleLowerCase().includes(query));
    let i = matches && matches.findIndex(item => item.key === this.match);
    if (matches.length) {
      i = event.shiftKey ? (i <= 0 ? matches.length - 1 : i - 1) : (i + 1) % matches.length;
      this.match = matches[i].key;
      this.props.onJump(this.match);
    }
    this.setState({results: matches.length ? (i + 1) + ' / ' + matches.length : '0'});
  };

  // Keep a cross-window selection by sequence, never by recycled DOM position.
  select = event => {
    if (!(event.ctrlKey || event.metaKey || event.shiftKey) || event.target.closest('a,button,input')) return;
    const row = event.target.closest('[data-seq]');
    if (!row) return;
    const key = Number(row.dataset.seq);
    const start = this.props.items.findIndex(item => item.key === this.lastSelected);
    const end = this.props.items.findIndex(item => item.key === key);
    if (event.shiftKey && start >= 0) {
      for (let i = Math.min(start, end); i <= Math.max(start, end); i++) {
        const item = this.props.items[i];
        if (item.msg) this.selected.add(item.key);
      }
    } else if (this.selected.has(key)) {
      this.selected.delete(key);
    } else {
      this.selected.add(key);
    }
    this.lastSelected = key;
    this.panel.focus({preventScroll: true});
    window.getSelection()?.removeAllRanges();
    this.markSelection();
  };

  copy = event => {
    if (!this.selected.size || event.target !== this.panel || !window.getSelection()?.isCollapsed) return;
    const text = this.props.items.filter(item => this.selected.has(item.key)).map(rowText).join('\n');
    event.clipboardData.setData('text/plain', text);
    event.preventDefault();
  };

  markSelection() {
    for (const node of this.root.current.querySelectorAll('[data-seq]')) {
      node.classList.toggle('message-selected', this.selected.has(Number(node.dataset.seq)));
    }
  }

  // Find the first intersecting message, excluding date and gap separators.
  capture() {
    const {panel} = this;
    this.top = panel.scrollTop;
    const box = panel.getBoundingClientRect();
    const nodes = this.root.current.querySelectorAll('[data-testid="msg"]');
    let low = 0, high = nodes.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (nodes[mid].getBoundingClientRect().bottom <= box.top) low = mid + 1;
      else high = mid;
    }
    const node = nodes[low];
    const top = node?.getBoundingClientRect().top;
    if (top < box.bottom) {
      this.anchor = {key: Number(node.dataset.seq), offset: top - box.top};
      return true;
    }
    return false;
  }

  track() {
    const {panel} = this;
    this.following = panel.scrollHeight - panel.scrollTop - panel.clientHeight <= FOLLOW_DISTANCE;
    return this.capture();
  }

  // After a change of width the rows have moved, but the observer has not run yet.
  // The anchor is still the right one: do not replace it with the row that got there.
  resized() {
    return this.anchor && this.width !== this.panel.clientWidth;
  }

  scroll = event => {
    const {panel, layout, range} = this;
    if (this.resized()) {
      this.adjust();
      return;
    }
    const found = this.track();
    this.props.onScroll?.(event);
    if (!layout || this.target) return;
    const index = found ? layout.index.get(this.anchor.key) : layout.at(panel.scrollTop);
    if (!found) {
      // A scrollbar drag can land entirely inside a spacer.
      this.anchor = {key: this.props.items[index].key, offset: layout.offsets[index] - panel.scrollTop};
      // No old row can cover the next paint. Commit the sought range in
      // this scroll event even when React has other pending work.
      flushSync(() => this.forceUpdate());
      return;
    }
    if ((range.start > 0 && index < range.start + 8) ||
        (range.end < this.props.items.length && index + Math.ceil(panel.clientHeight / 32) + 6 >= range.end)) {
      this.forceUpdate();
    }
  };

  jump(key, align = 'center', done) {
    this.target = {key, align};
    this.following = align === 'end';
    this.forceUpdate(done);
  }

  commit() {
    const {root, layout, range} = this;
    const mounted = new Set();
    if (layout) {
      const children = root.current.children;
      for (let i = range.start; i < range.end; i++) {
        const row = children[1 + i - range.start];
        mounted.add(row);
        if (!this.observed.has(row)) this.observer.observe(row);
      }
    }
    for (const row of this.observed) {
      if (!mounted.has(row)) this.observer.unobserve(row);
    }
    this.observed = mounted;
    this.markSelection();
    this.adjust();
  }

  adjust() {
    const {panel, layout, range, target} = this;
    const list = this.root.current;
    if (!list || !panel) return;
    this.width = panel.clientWidth;
    if (layout) {
      const children = list.children;
      for (let i = range.start; i < range.end; i++) {
        const row = children[1 + i - range.start];
        const style = getComputedStyle(row);
        const height = row.getBoundingClientRect().height + parseFloat(style.marginTop) + parseFloat(style.marginBottom);
        if (height > 0) this.sizes.set(this.props.items[i].key, height);
      }
    }
    const key = target?.key ?? this.anchor?.key;
    const row = key === 'unread' ? list.querySelector('[data-testid="unread-divider"]') :
      typeof key === 'number' && list.querySelector('[data-seq="' + key + '"]');
    if (this.following) {
      panel.scrollTop = panel.scrollHeight;
    } else if (row) {
      const rect = row.getBoundingClientRect();
      const desired = target ? (target.align === 'start' ? 0 : (panel.clientHeight - rect.height) / 2) :
        this.anchor.offset;
      const delta = rect.top - panel.getBoundingClientRect().top - desired;
      if (Math.abs(delta) > 0.5) panel.scrollTop += delta;
    }
    if (target) {
      // A short conversation may have no scrollbar and fire no scroll event.
      this.following = panel.scrollHeight - panel.scrollTop - panel.clientHeight <= FOLLOW_DISTANCE;
    }
    this.target = null;
    this.capture();
    this.props.onLayout();
  }

  render() {
    const {items, className, draw, high} = this.props;
    // Keep medium histories available to browser find / text selection.
    // A large server high-water mark lets us start windowing while paging.
    const virtual = items.length > 1200 || (high > 1200 && items.length > 220);
    this.layout = virtual ? new RowLayout(items, this.sizes) : null;
    let focus = this.target?.key ?? (this.following ? null : this.anchor?.key);
    if (this.layout && focus != null && !this.layout.index.has(focus)) {
      // The anchor was deleted. Keep the current viewport populated.
      focus = items[this.layout.at(this.panel?.scrollTop || 0)].key;
    }
    const range = this.range = this.layout?.range(focus, this.panel?.clientHeight || 800);
    const page = range ? items.slice(range.start, range.end) : items;
    return (
      <>
        {this.state.search &&
          <div className="message-find">
            <input ref={this.search} type="search" placeholder={this.props.searchLabel}
              aria-label={this.props.searchLabel} onKeyDown={this.find} />
            <output>{this.state.results}</output>
            <button aria-label={iconLabel('close')} type="button" onClick={() => this.setState({search: false})}>×</button>
          </div>}
        <ul id="scroller" onClick={this.select} ref={this.root} className={className + (virtual ? ' virtual' : '')}
          data-row-count={items.length}>
          {range && <li aria-hidden="true" style={{height: range.before}} />}
          {page.map(item => item.node || draw(item))}
          {range && <li aria-hidden="true" style={{height: range.after}} />}
        </ul>
      </>
    );
  }
}
