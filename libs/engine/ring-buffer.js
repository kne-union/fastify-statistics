class RingBuffer {
  constructor(options = {}) {
    this.capacityBytes = options.capacityBytes ?? 1024 * 1024;
    this.maxItems = options.maxItems ?? 50000;
    this.highWatermark = options.highWatermark ?? 0.8;
    this.items = [];
    this.head = 0;
    this.bytes = 0;
    this.dropped = 0;
    this.droppedWindows = new Set();
  }

  get length() {
    return this.items.length - this.head;
  }

  _sizeOf() {
    // Avoid JSON.stringify on hot path — fixed estimate
    return 192;
  }

  _compactIfNeeded() {
    if (this.head === 0) return;
    if (this.head < 1024 && this.head * 2 < this.items.length) return;
    this.items = this.items.slice(this.head);
    this.head = 0;
  }

  utilization() {
    const byBytes = this.capacityBytes <= 0 ? 0 : this.bytes / this.capacityBytes;
    const byCount = this.maxItems <= 0 ? 0 : this.length / this.maxItems;
    return Math.max(byBytes, byCount);
  }

  _dropOldest() {
    if (this.length === 0) return false;
    const removed = this.items[this.head++];
    this.bytes -= this._sizeOf(removed);
    if (this.bytes < 0) this.bytes = 0;
    this.dropped += 1;
    if (removed.seriesKey != null && removed.ts != null) {
      this.droppedWindows.add(`${removed.seriesKey}|${removed.ts}`);
    }
    this._compactIfNeeded();
    return true;
  }

  push(item) {
    const size = this._sizeOf(item);
    const critical = item.critical === true;
    while (this.length >= this.maxItems || this.bytes + size > this.capacityBytes) {
      if (critical) {
        if (!this._dropOldest()) {
          this.dropped += 1;
          return false;
        }
      } else {
        this.dropped += 1;
        if (item.seriesKey != null && item.ts != null) {
          this.droppedWindows.add(`${item.seriesKey}|${item.ts}`);
        }
        return false;
      }
    }
    if (!critical && this.utilization() >= this.highWatermark) {
      if (Math.random() < 0.5) {
        this.dropped += 1;
        if (item.seriesKey != null && item.ts != null) {
          this.droppedWindows.add(`${item.seriesKey}|${item.ts}`);
        }
        return false;
      }
    }
    this.items.push(item);
    this.bytes += size;
    return true;
  }

  drain(maxItems = Infinity) {
    const n = Math.min(this.length, maxItems);
    if (n <= 0) return [];
    const out = this.items.slice(this.head, this.head + n);
    this.head += n;
    this.bytes -= out.length * 192;
    if (this.bytes < 0) this.bytes = 0;
    this._compactIfNeeded();
    return out;
  }

  takeDroppedWindows() {
    const out = [...this.droppedWindows];
    this.droppedWindows.clear();
    return out;
  }
}

module.exports = { RingBuffer };
