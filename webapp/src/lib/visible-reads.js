// Each row must remain visible for the entire delay. Re-check geometry and
// focus at the deadline as layout can change without a scroll event.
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
    const now = Date.now();
    let high = 0;
    let next = Infinity;
    for (const seq of this.since.keys()) {
      if (!visible.has(seq)) {
        this.since.delete(seq);
      }
    }
    for (const seq of visible) {
      if (!Number.isSafeInteger(seq) || seq <= 0) {
        continue;
      }
      const start = this.since.get(seq) ?? now;
      this.since.set(seq, start);
      if (start + this.delay <= now) {
        high = Math.max(high, seq);
      } else {
        next = Math.min(next, start + this.delay);
      }
    }
    if (high) {
      this.send(high);
      for (const seq of this.since.keys()) {
        if (seq <= high) {
          this.since.delete(seq);
        }
      }
    }
    if (next !== Infinity) {
      this.timer = setTimeout(() => this.update(), next - now);
    }
  }
}

export function visibleSequences(panel, topic) {
  const result = new Set();
  if (!panel || !topic?.isSubscribed() || topic._revoked || document.hidden || !document.hasFocus()) {
    return result;
  }
  const box = panel.getBoundingClientRect();
  const top = Math.max(0, box.top), bottom = Math.min(window.innerHeight, box.bottom);
  if (top >= bottom || box.width <= 0) {
    return result;
  }
  for (const row of panel.querySelectorAll('[data-testid="msg"]')) {
    const seq = Number(row.dataset.seq);
    if (seq <= (topic.read || 0) || seq > topic.maxMsgSeq()) {
      continue;
    }
    const rect = row.getBoundingClientRect();
    if (rect.height > 0 && rect.bottom > top && rect.top < bottom &&
        rect.right > Math.max(0, box.left) && rect.left < Math.min(window.innerWidth, box.right)) {
      result.add(seq);
    }
  }
  return result;
}
