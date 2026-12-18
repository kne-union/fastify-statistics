const { LEVEL_MS, truncateWindowStart, nextWindowStart } = require('./series-key');

class TimeWheel {
  constructor(options = {}) {
    this.activeLevel = options.activeLevel || '1m';
    this.lateBucketCount = options.lateBucketCount ?? 5;
    this.lateMs = this.lateBucketCount * (LEVEL_MS[this.activeLevel] || LEVEL_MS['1m']);
    this.lateEvents = 0;
  }

  windowStart(ts, level = this.activeLevel) {
    return truncateWindowStart(ts, level);
  }

  windowEnd(windowStart, level = this.activeLevel) {
    return nextWindowStart(windowStart, level);
  }

  /**
   * @returns {{ accepted: boolean, windowStart: number|null, late: boolean }}
   */
  assign(ts, now = Date.now()) {
    const windowStart = this.windowStart(ts);
    const oldest = this.windowStart(now) - (this.lateBucketCount - 1) * (LEVEL_MS[this.activeLevel] || LEVEL_MS['1m']);
    if (ts < oldest) {
      this.lateEvents += 1;
      return { accepted: false, windowStart: null, late: true };
    }
    if (ts > now + this.lateMs) {
      this.lateEvents += 1;
      return { accepted: false, windowStart: null, late: true };
    }
    return { accepted: true, windowStart, late: false };
  }
}

module.exports = { TimeWheel };
