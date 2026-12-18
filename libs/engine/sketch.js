/**
 * Lightweight mergeable quantile sketch (fixed buckets log-ish).
 * Approximate DDSketch-style: relative error via geometric buckets.
 */
class SimpleSketch {
  constructor(options = {}) {
    this.gamma = options.gamma || 1.05; // ~5% relative
    this.counts = new Map(); // bucketIndex -> count
    this.n = 0;
    this.sum = 0;
  }

  _index(value) {
    // Bucket 0 is reserved for exact zeros; positive values start at 1.
    if (!(value > 0)) return 0;
    return 1 + Math.floor(Math.log(value) / Math.log(this.gamma));
  }

  _value(index) {
    if (index === 0) return 0;
    return Math.pow(this.gamma, index - 1);
  }

  add(value, count = 1) {
    if (!Number.isFinite(value) || value < 0) return;
    const idx = this._index(value);
    this.counts.set(idx, (this.counts.get(idx) || 0) + count);
    this.n += count;
    this.sum += value * count;
  }

  merge(other) {
    if (!other) return this;
    for (const [idx, c] of other.counts.entries()) {
      this.counts.set(idx, (this.counts.get(idx) || 0) + c);
    }
    this.n += other.n;
    this.sum += other.sum;
    return this;
  }

  clone() {
    const s = new SimpleSketch({ gamma: this.gamma });
    s.counts = new Map(this.counts);
    s.n = this.n;
    s.sum = this.sum;
    return s;
  }

  quantile(q) {
    if (this.n <= 0) return 0;
    const target = Math.max(1, Math.ceil(q * this.n));
    const idxs = [...this.counts.keys()].sort((a, b) => a - b);
    let acc = 0;
    for (const idx of idxs) {
      acc += this.counts.get(idx);
      if (acc >= target) return this._value(idx);
    }
    return this._value(idxs[idxs.length - 1] || 0);
  }

  toJSON() {
    return {
      gamma: this.gamma,
      n: this.n,
      sum: this.sum,
      counts: [...this.counts.entries()]
    };
  }

  static fromJSON(data) {
    const s = new SimpleSketch({ gamma: data.gamma || 1.05 });
    s.n = data.n || 0;
    s.sum = data.sum || 0;
    s.counts = new Map(data.counts || []);
    return s;
  }

  /**
   * Single-sample WAL delta (NOT a full snapshot).
   * Replay must add() once — never merge full toJSON() snapshots.
   */
  static sampleDelta(value, gamma = 1.05) {
    return { kind: 'sample', value, gamma };
  }

  static mergeDelta(base, delta) {
    if (!delta) return base ? base.clone() : new SimpleSketch();
    // Prefer single-sample form
    if (delta.kind === 'sample' || (delta.value != null && !delta.counts)) {
      const out = base ? base.clone() : new SimpleSketch({ gamma: delta.gamma || 1.05 });
      out.add(delta.value);
      return out;
    }
    const out = base ? base.clone() : new SimpleSketch({ gamma: delta.gamma || 1.05 });
    return out.merge(SimpleSketch.fromJSON(delta));
  }
}

module.exports = { SimpleSketch };
