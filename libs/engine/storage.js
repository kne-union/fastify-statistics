const { truncateWindowStart, nextWindowStart } = require('./series-key');

const ROLLUP_CHAIN = [
  { level: '5m', from: '1m' },
  { level: '1h', from: '5m' },
  { level: '1d', from: '1h' },
  { level: '1w', from: '1d' },
  { level: '1mo', from: '1d' }
];

class Storage {
  constructor({ models, instanceId, backfillInstanceId = 'backfill', rollupInstanceId = 'rollup', Op, log }) {
    this.models = models;
    this.instanceId = instanceId;
    this.backfillInstanceId = backfillInstanceId;
    this.rollupInstanceId = rollupInstanceId;
    this.Op = Op;
    this.log = log || console;
  }

  _windowRow(input) {
    const iid = input.instanceId || this.instanceId;
    const atomicValues = input.atomicValues || {};
    return {
      seriesKey: input.seriesKey,
      instanceId: iid,
      level: input.level,
      windowStart: new Date(input.windowStart),
      sum: atomicValues.sum ?? 0,
      count: atomicValues.count ?? 0,
      min: atomicValues.min ?? null,
      max: atomicValues.max ?? null,
      bucketsJson: atomicValues.buckets ? JSON.stringify(atomicValues.buckets) : null,
      sketchBlob: atomicValues.sketch ? (typeof atomicValues.sketch === 'string' ? atomicValues.sketch : JSON.stringify(atomicValues.sketch)) : null,
      completeness: input.completeness || 'complete'
    };
  }

  async upsertWindow(input) {
    const row = this._windowRow(input);
    const where = {
      seriesKey: row.seriesKey,
      instanceId: row.instanceId,
      level: row.level,
      windowStart: row.windowStart
    };
    const values = {
      sum: row.sum,
      count: row.count,
      min: row.min,
      max: row.max,
      bucketsJson: row.bucketsJson,
      sketchBlob: row.sketchBlob,
      completeness: row.completeness
    };
    const [found, created] = await this.models.seriesWindowAgg.findOrCreate({
      where,
      defaults: { ...where, ...values }
    });
    if (!created) await found.update(values);
    return found;
  }

  /**
   * Batch upsert windows. Uses bulkCreate + ON CONFLICT when dialect supports it;
   * falls back to chunked findOrCreate otherwise.
   */
  async upsertWindowsBulk(rows, { chunkSize = 500 } = {}) {
    if (!rows?.length) return { written: 0 };
    const Model = this.models.seriesWindowAgg;
    const prepared = rows.map(r => this._windowRow(r));
    const dialect = Model.sequelize?.getDialect?.() || '';
    let written = 0;
    for (let i = 0; i < prepared.length; i += chunkSize) {
      const chunk = prepared.slice(i, i + chunkSize);
      if (dialect === 'postgres' || dialect === 'mysql' || dialect === 'sqlite') {
        await Model.bulkCreate(chunk, {
          updateOnDuplicate: ['sum', 'count', 'min', 'max', 'bucketsJson', 'sketchBlob', 'completeness', 'updatedAt']
        });
        written += chunk.length;
      } else {
        for (const row of chunk) {
          await this.upsertWindow({
            seriesKey: row.seriesKey,
            instanceId: row.instanceId,
            level: row.level,
            windowStart: row.windowStart,
            atomicValues: {
              sum: row.sum,
              count: row.count,
              min: row.min,
              max: row.max,
              buckets: row.bucketsJson ? JSON.parse(row.bucketsJson) : null,
              sketch: row.sketchBlob ? JSON.parse(row.sketchBlob) : null
            },
            completeness: row.completeness
          });
          written += 1;
        }
      }
    }
    return { written };
  }

  async upsertGauge({ seriesKey, value, ts, instanceId }) {
    const iid = instanceId || this.instanceId;
    const where = { seriesKey, instanceId: iid };
    const values = { value, ts: new Date(ts) };
    const [row, created] = await this.models.gaugeLast.findOrCreate({
      where,
      defaults: { ...where, ...values }
    });
    if (!created) await row.update(values);
    return row;
  }

  async getGauge(seriesKey, { instanceId } = {}) {
    const where = { seriesKey };
    if (instanceId) where.instanceId = instanceId;
    const rows = await this.models.gaugeLast.findAll({ where, order: [['ts', 'DESC']], limit: 1 });
    return rows[0] || null;
  }

  async queryWindows({ seriesKeys, level, from, to, instanceId }) {
    const where = {
      level,
      windowStart: { [this.Op.gte]: new Date(from), [this.Op.lt]: new Date(to) }
    };
    if (seriesKeys?.length) where.seriesKey = { [this.Op.in]: seriesKeys };
    if (instanceId) where.instanceId = instanceId;
    return this.models.seriesWindowAgg.findAll({ where });
  }

  /**
   * Sum counters/histograms across instances for the same seriesKey+window.
   */
  mergeRows(rows) {
    const map = new Map();
    for (const row of rows) {
      const key = `${row.seriesKey}|${+new Date(row.windowStart)}`;
      let acc = map.get(key);
      if (!acc) {
        acc = {
          seriesKey: row.seriesKey,
          windowStart: +new Date(row.windowStart),
          sum: 0,
          count: 0,
          min: null,
          max: null,
          completeness: 'complete',
          sketch: null
        };
        map.set(key, acc);
      }
      acc.sum += Number(row.sum) || 0;
      acc.count += Number(row.count) || 0;
      if (row.min != null) acc.min = acc.min == null ? row.min : Math.min(acc.min, row.min);
      if (row.max != null) acc.max = acc.max == null ? row.max : Math.max(acc.max, row.max);
      if (row.completeness && row.completeness !== 'complete') {
        if (row.completeness === 'unrecoverable' || acc.completeness === 'unrecoverable') {
          acc.completeness = 'unrecoverable';
        } else {
          acc.completeness = 'incomplete';
        }
      }
      if (row.sketchBlob) {
        try {
          const { SimpleSketch } = require('./sketch');
          const part = SimpleSketch.fromJSON(JSON.parse(row.sketchBlob));
          acc.sketch = acc.sketch ? acc.sketch.merge(part) : part;
        } catch {
          /* ignore */
        }
      }
    }
    return [...map.values()];
  }

  async hasNonBackfillOverlap({ seriesKeys, level, from, to }) {
    const where = {
      level,
      windowStart: { [this.Op.gte]: new Date(from), [this.Op.lt]: new Date(to) },
      instanceId: { [this.Op.ne]: this.backfillInstanceId }
    };
    if (seriesKeys?.length) where.seriesKey = { [this.Op.in]: seriesKeys };
    const count = await this.models.seriesWindowAgg.count({ where });
    return count > 0;
  }

  async getWatermark(leaseKey, level) {
    const row = await this.models.aggregationWatermark.findOne({ where: { leaseKey, level } });
    return row ? +new Date(row.nextWindowStart) : null;
  }

  async setWatermark(leaseKey, level, nextWindowStart, { force = false } = {}) {
    const where = { leaseKey, level };
    const next = +new Date(nextWindowStart);
    const existing = await this.getWatermark(leaseKey, level);
    // Default: only move forward (catch-up). force=true allows rewind for ops/rebuild.
    if (!force && existing != null && next < existing) {
      return { skipped: true, nextWindowStart: existing };
    }
    const values = { nextWindowStart: new Date(next) };
    const [row, created] = await this.models.aggregationWatermark.findOrCreate({
      where,
      defaults: { ...where, ...values }
    });
    if (!created) await row.update(values);
    return { skipped: false, nextWindowStart: next, row };
  }

  async listWatermarks(leaseKey) {
    const rows = await this.models.aggregationWatermark.findAll({
      where: { leaseKey }
    });
    return rows.map(r => ({
      leaseKey: r.leaseKey,
      level: r.level,
      nextWindowStart: +new Date(r.nextWindowStart)
    }));
  }

  /**
   * Cross-dialect rollup lease via compare-and-swap on rollup_lease.
   * Acquires if unowned, expired, or already owned by this instance.
   */
  async tryAcquireLease(leaseKey, instanceId, ttlMs = 15000) {
    const Model = this.models.rollupLease;
    if (!Model) {
      throw new Error('rollupLease model missing');
    }
    const now = Date.now();
    const expiresAt = new Date(now + ttlMs);
    await Model.findOrCreate({
      where: { leaseKey },
      defaults: {
        leaseKey,
        ownerInstanceId: null,
        expiresAt: new Date(0)
      }
    });
    const [affected] = await Model.update(
      { ownerInstanceId: instanceId, expiresAt },
      {
        where: {
          leaseKey,
          [this.Op.or]: [{ ownerInstanceId: instanceId }, { ownerInstanceId: null }, { expiresAt: { [this.Op.lte]: new Date(now) } }]
        }
      }
    );
    return affected > 0;
  }

  async renewLease(leaseKey, instanceId, ttlMs = 15000) {
    const Model = this.models.rollupLease;
    if (!Model) return false;
    const [affected] = await Model.update({ expiresAt: new Date(Date.now() + ttlMs) }, { where: { leaseKey, ownerInstanceId: instanceId } });
    return affected > 0;
  }

  async releaseLease(leaseKey, instanceId) {
    const Model = this.models.rollupLease;
    if (!Model) return;
    await Model.update({ ownerInstanceId: null, expiresAt: new Date(0) }, { where: { leaseKey, ownerInstanceId: instanceId } });
  }

  async rebuildRollup({ from, to, levels, leaseKey, advanceWatermark = false }) {
    const chain = levels ? ROLLUP_CHAIN.filter(x => levels.includes(x.level)) : ROLLUP_CHAIN;
    const advanced = [];
    for (const step of chain) {
      await this._rollupLevel(step.from, step.level, from, to);
      if (advanceWatermark && leaseKey) {
        // Closed parent windows only: watermark points at next window to build
        const closedTo = truncateWindowStart(to, step.level);
        if (closedTo > from) {
          await this.setWatermark(leaseKey, step.level, closedTo);
          advanced.push({ level: step.level, nextWindowStart: closedTo });
        }
      }
    }
    return { advanced };
  }

  async _rollupLevel(fromLevel, toLevel, from, to) {
    // Expand read range to cover parent buckets that intersect [from, to)
    const readFrom = truncateWindowStart(from, toLevel);
    const rows = await this.queryWindows({ level: fromLevel, from: readFrom, to });
    const merged = this.mergeRows(rows);
    const buckets = new Map();
    for (const row of merged) {
      const ws = truncateWindowStart(row.windowStart, toLevel);
      const wsEnd = nextWindowStart(ws, toLevel);
      // Only closed parent windows; a partially filled week/month must not be
      // stored as if the whole bucket were aggregated.
      if (wsEnd <= from || ws >= to || wsEnd > to) continue;
      const key = `${row.seriesKey}|${ws}`;
      let acc = buckets.get(key);
      if (!acc) {
        acc = {
          seriesKey: row.seriesKey,
          windowStart: ws,
          sum: 0,
          count: 0,
          min: null,
          max: null,
          completeness: 'complete',
          sketch: null
        };
        buckets.set(key, acc);
      }
      acc.sum += row.sum;
      acc.count += row.count;
      if (row.min != null) acc.min = acc.min == null ? row.min : Math.min(acc.min, row.min);
      if (row.max != null) acc.max = acc.max == null ? row.max : Math.max(acc.max, row.max);
      if (row.completeness !== 'complete') {
        acc.completeness = row.completeness === 'unrecoverable' || acc.completeness === 'unrecoverable' ? 'unrecoverable' : 'incomplete';
      }
      if (row.sketch) {
        acc.sketch = acc.sketch ? acc.sketch.merge(row.sketch) : row.sketch;
      }
    }
    for (const acc of buckets.values()) {
      await this.upsertWindow({
        seriesKey: acc.seriesKey,
        level: toLevel,
        windowStart: acc.windowStart,
        atomicValues: {
          sum: acc.sum,
          count: acc.count,
          min: acc.min,
          max: acc.max,
          sketch: acc.sketch ? acc.sketch.toJSON() : null
        },
        completeness: acc.completeness,
        // Single rollup writer identity — not per-process flush instance
        instanceId: this.rollupInstanceId || 'rollup'
      });
    }
  }
}

module.exports = { Storage, ROLLUP_CHAIN };
