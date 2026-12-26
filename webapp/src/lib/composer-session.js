// One instance per account. Only peer previews and upload reminders survive
// a tab reload. File bytes, retry callbacks and typed text stay in memory.
const MAX_UPLOAD_BYTES = 64 * 1024 * 1024;

export default class ComposerSession {
  edits = new WeakMap();
  drafts = new Map();
  uploads = new Set();
  previews = new Map();

  constructor(server, uid, changed) {
    this.key = JSON.stringify(['tinode-composer', server, uid]);
    this.changed = changed;
    try {
      const saved = JSON.parse(sessionStorage.getItem(this.key) || '{}');
      this.previews = new Map(saved.previews);
      for (const {topic, name} of saved.uploads || []) {
        this.uploads.add({topic, name, failed: true});
      }
    } catch {
      // Storage may be disabled. The in-memory retry is still usable.
    }
  }

  get failures() {
    return [...this.uploads].filter(entry => entry.failed);
  }

  save() {
    try {
      if (this.uploads.size || this.previews.size) {
        const uploads = [...this.uploads].map(({topic, name}) => ({topic, name}));
        sessionStorage.setItem(this.key, JSON.stringify({uploads, previews: [...this.previews]}));
      } else {
        sessionStorage.removeItem(this.key);
      }
    } catch {
      // Keep the live copy even if the tab's storage quota is exhausted.
    }
  }

  retry(entry, view) {
    if (!this.uploads.has(entry) || !entry.failed || !entry.retry) return;
    const topic = view.props.tinode.cacheGetTopic(entry.topic);
    if (!topic || topic._deleted || topic._revoked) return;
    entry.retry(view, topic, entry);
  }

  reserved(except) {
    let total = 0;
    for (const item of this.uploads) {
      if (item !== except) total += item.size || 0;
    }
    return total;
  }

  // No new recordings: this limits the excess to a single one.
  get full() {
    return this.reserved() >= MAX_UPLOAD_BYTES;
  }

  // Reserve bytes before upload so simultaneous failures cannot overflow
  // the account budget. A retry transfers its reservation atomically. A voice
  // recording has no other copy: over the budget it is kept for a later retry.
  track(uploader, topic, name, retry, size = 0, previous, recording = false) {
    if (this.closed || (previous && !this.uploads.has(previous))) return false;
    if (this.reserved(previous) + size > MAX_UPLOAD_BYTES) {
      if (recording && !previous) {
        this.uploads.add({topic, name, retry, size, failed: true});
        this.save();
        this.changed(this.failures);
      }
      return false;
    }
    if (previous) this.uploads.delete(previous);
    const entry = {topic, name, retry, size};
    this.uploads.add(entry);
    this.save();
    if (previous) this.changed(this.failures);
    uploader.finishUpload = failed => {
      if (!this.uploads.has(entry)) return;
      if (failed) {
        entry.failed = true;
        this.changed(this.failures);
      } else {
        this.remove(entry);
      }
    };
    return true;
  }

  remove(entry) {
    if (!this.uploads.delete(entry)) return false;
    this.save();
    this.changed(this.failures);
    return true;
  }

  // The chat is not accessible any more, neither are its Retry and Cancel.
  forget(topic) {
    for (const entry of [...this.uploads]) {
      if (entry.topic === topic) this.remove(entry);
    }
  }

  close() {
    this.closed = true;
    this.drafts.clear();
    this.edits = new WeakMap();
    this.onCommit = null;
    this.uploads.clear();
    this.previews.clear();
    this.save();
  }
}
