// Stable sequence keys let a prepend or late insert move the origin without
// moving the reader. Use a cumulative height table for scrollbar seeks.
export class RowLayout {
  constructor(items, sizes) {
    this.index = new Map();
    this.offsets = [0];
    items.forEach(({key}, i) => {
      this.index.set(key, i);
      this.offsets.push(this.offsets[i] + (sizes.get(key) || 64));
    });
  }

  at(y) {
    let low = 0, high = this.offsets.length - 1;
    while (low + 1 < high) {
      const mid = (low + high) >>> 1;
      if (this.offsets[mid] <= y) low = mid;
      else high = mid;
    }
    return low;
  }

  range(anchor, height) {
    const size = this.index.size;
    const index = this.index.get(anchor) ?? size - 1;
    // Leave room for rows taller than the viewport and rapid wheel events.
    const radius = Math.ceil(height / 32) + 12;
    const start = Math.max(0, index - radius);
    const end = Math.min(size, index + radius + 1);
    return {start, end, before: this.offsets[start], after: this.offsets[size] - this.offsets[end]};
  }
}
