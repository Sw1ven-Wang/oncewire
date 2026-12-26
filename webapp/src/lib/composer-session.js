// One instance per account. Only peer previews and upload reminders survive
// a tab reload. File bytes, retry callbacks and typed text stay in memory.
export default class ComposerSession {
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

  track(uploader, topic, name, retry) {
    if (this.closed) return;
    const entry = {topic, name, retry};
    this.uploads.add(entry);
    this.save();
    uploader.finishUpload = failed => {
      if (!this.uploads.has(entry)) return;
      if (failed) {
        entry.failed = true;
        this.changed(this.failures);
      } else {
        this.remove(entry);
      }
    };
  }

  remove(entry) {
    if (!this.uploads.delete(entry)) return false;
    this.save();
    this.changed(this.failures);
    return true;
  }

  close() {
    this.closed = true;
    this.drafts.clear();
    this.uploads.clear();
    this.previews.clear();
    this.save();
  }
}
