// Remember actual intersections while scrolling. A jump contributes only
// its destination. Blur, backgrounding and conversation changes cancel dwell.
export default class VisibleReads {
  constructor(delay, sample, send) {
    this.delay = delay;
    this.sample = sample;
    this.send = send;
    this.since = new Map();
  }

  cancel() {
    clearTimeout(this.timer);
    this.since.clear();
  }

  update() {
    clearTimeout(this.timer);
    const visible = this.sample();
    if (!visible) {
      this.cancel();
      return;
    }
    const now = Date.now();
    for (const seq of visible) {
      if (Number.isSafeInteger(seq) && seq > 0 && !this.since.has(seq)) {
        this.since.set(seq, now);
      }
    }
    let next = Infinity;
    const ready = [];
    for (const [seq, start] of this.since) {
      if (start + this.delay <= now) {
        ready.push(seq);
        this.since.delete(seq);
      } else {
        next = Math.min(next, start + this.delay);
      }
    }
    if (ready.length) {
      this.send(ready);
    }
    if (next !== Infinity) {
      this.timer = setTimeout(() => this.update(), next - now);
    }
  }
}

export function visibleSequences(panel, topic) {
  if (!panel || !topic?.isSubscribed() || topic._revoked || topic._readDisabled ||
      document.hidden || !document.hasFocus()) {
    return null;
  }
  const box = panel.getBoundingClientRect();
  const top = Math.max(0, box.top), bottom = Math.min(window.innerHeight, box.bottom);
  if (top >= bottom || box.width <= 0) {
    return null;
  }
  const result = new Set();
  for (const row of panel.querySelectorAll('[data-testid="msg"]')) {
    const seq = Number(row.dataset.seq);
    if (seq <= Math.max(topic.read || 0, topic._reportedRead || 0) || seq > topic.maxMsgSeq()) {
      continue;
    }
    const rect = row.getBoundingClientRect();
    const exposed = Math.min(rect.bottom, bottom) - Math.max(rect.top, top);
    if (rect.height > 0 && exposed >= Math.min(rect.height, bottom - top) / 2 &&
        rect.right > Math.max(0, box.left) && rect.left < Math.min(window.innerWidth, box.right)) {
      result.add(seq);
    }
  }
  return result;
}
