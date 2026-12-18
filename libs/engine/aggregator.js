const { fail, codes } = require('./errors');
const { SimpleSketch } = require('./sketch');

function emptySlot(kind) {
  if (kind === 'gauge') {
    return { kind, last: null, ts: null, incomplete: false };
  }
  if (kind === 'histogram') {
    return {
      kind,
      count: 0,
      sum: 0,
      min: Number.POSITIVE_INFINITY,
      max: Number.NEGATIVE_INFINITY,
      buckets: null,
      sketch: new SimpleSketch(),
      incomplete: false
    };
  }
  return {
    kind: 'counter',
    count: 0,
    sum: 0,
    min: Number.POSITIVE_INFINITY,
    max: Number.NEGATIVE_INFINITY,
    incomplete: false
  };
}

class Aggregator {
  constructor({ registry, timeWheel, onDelta }) {
    this.registry = registry;
    this.timeWheel = timeWheel;
    this.onDelta = onDelta || (() => {});
    this.slots = new Map(); // key: `${seriesId}:${windowStart}` or `g:${seriesId}` for gauge
    this.dropped = 0;
    this.accepted = 0;
    this.incompleteWindows = new Set(); // `${seriesKey}|${windowStart}`
  }

  _slotKey(seriesId, windowStart) {
    return `${seriesId}:${windowStart}`;
  }

  _gaugeKey(seriesId) {
    return `g:${seriesId}`;
  }

  getSlot(seriesId, windowStart) {
    const key = this._slotKey(seriesId, windowStart);
    let slot = this.slots.get(key);
    if (!slot) {
      const series = this.registry.getSeriesById(seriesId);
      slot = emptySlot(series.kind);
      this.slots.set(key, slot);
    }
    return slot;
  }

  markIncomplete(seriesKey, windowStart) {
    this.incompleteWindows.add(`${seriesKey}|${windowStart}`);
    const series = this.registry.getSeriesByKey(seriesKey);
    if (series) {
      const slot = this.getSlot(series.id, windowStart);
      slot.incomplete = true;
    }
  }

  markUnrecoverable(seriesKey, windowStart) {
    const series = this.registry.getSeriesByKey(seriesKey);
    if (series) {
      const slot = this.getSlot(series.id, windowStart);
      slot.incomplete = true;
      slot.unrecoverable = true;
    }
    this.incompleteWindows.add(`${seriesKey}|${windowStart}`);
  }

  markAllActiveUnrecoverable() {
    for (const item of this.listActiveWindows()) {
      const series = this.registry.getSeriesById(item.seriesId);
      if (series) this.markUnrecoverable(series.seriesKey, item.windowStart);
    }
  }

  record(seriesId, value = 1, ts = Date.now()) {
    const series = this.registry.getSeriesById(seriesId);
    if (series.kind !== 'counter') {
      fail(codes.E_KIND_MISMATCH, 'record() requires counter; use observe/set', { kind: series.kind });
    }
    if (series.metric.deprecated) {
      fail(codes.E_UNREGISTERED_SERIES, `metric deprecated: ${series.name}`);
    }
    const amount = Number(value);
    if (!Number.isFinite(amount)) return;
    const assign = this.timeWheel.assign(ts);
    if (!assign.accepted) return { late: true };
    const slot = this.getSlot(seriesId, assign.windowStart);
    slot.count += 1;
    slot.sum += amount;
    slot.min = Math.min(slot.min, amount);
    slot.max = Math.max(slot.max, amount);
    this.accepted += 1;
    this.onDelta({
      seriesKey: series.seriesKey,
      kind: 'counter',
      ts,
      payload: { sumDelta: amount, countDelta: 1 },
      critical: series.critical
    });
    return { late: false, windowStart: assign.windowStart };
  }

  observe(seriesId, value, ts = Date.now()) {
    const series = this.registry.getSeriesById(seriesId);
    if (series.kind !== 'histogram') {
      fail(codes.E_KIND_MISMATCH, 'observe() requires histogram', { kind: series.kind });
    }
    const sample = Number(value);
    if (!Number.isFinite(sample) || sample < 0) return;
    const assign = this.timeWheel.assign(ts);
    if (!assign.accepted) return { late: true };
    const slot = this.getSlot(seriesId, assign.windowStart);
    slot.count += 1;
    slot.sum += sample;
    slot.min = Math.min(slot.min, sample);
    slot.max = Math.max(slot.max, sample);
    slot.sketch.add(sample);
    this.accepted += 1;
    this.onDelta({
      seriesKey: series.seriesKey,
      kind: 'histogram',
      ts,
      payload: {
        countDelta: 1,
        sumDelta: sample,
        // Single-sample delta — never full sketch snapshot (avoids replay double-count)
        sketchDelta: SimpleSketch.sampleDelta(sample, slot.sketch.gamma)
      },
      critical: series.critical
    });
    return { late: false, windowStart: assign.windowStart };
  }

  set(seriesId, value, ts = Date.now()) {
    const series = this.registry.getSeriesById(seriesId);
    if (series.kind !== 'gauge') {
      fail(codes.E_KIND_MISMATCH, 'set() requires gauge', { kind: series.kind });
    }
    const next = Number(value);
    if (!Number.isFinite(next)) return;
    const key = this._gaugeKey(seriesId);
    this.slots.set(key, { kind: 'gauge', last: next, ts, incomplete: false });
    this.accepted += 1;
    this.onDelta({
      seriesKey: series.seriesKey,
      kind: 'gauge',
      ts,
      payload: { last: next, ts },
      critical: series.critical
    });
    return { late: false };
  }

  applyDelta(seriesKey, kind, ts, payload) {
    const series = this.registry.getSeriesByKey(seriesKey);
    if (!series) return;
    if (kind === 'gauge') {
      const key = this._gaugeKey(series.id);
      this.slots.set(key, {
        kind: 'gauge',
        last: payload.last,
        ts: payload.ts || ts,
        incomplete: false
      });
      return;
    }
    // Replay trusts event time — do not apply late-event filter
    const windowStart = this.timeWheel.windowStart(ts);
    const slot = this.getSlot(series.id, windowStart);
    if (kind === 'counter') {
      slot.count += payload.countDelta || 0;
      slot.sum += payload.sumDelta || 0;
      if (payload.sumDelta != null) {
        slot.min = Math.min(slot.min, payload.sumDelta);
        slot.max = Math.max(slot.max, payload.sumDelta);
      }
    } else if (kind === 'histogram') {
      slot.count += payload.countDelta || 0;
      slot.sum += payload.sumDelta || 0;
      const sd = payload.sketchDelta;
      if (sd && (sd.kind === 'sample' || (sd.value != null && !sd.counts))) {
        slot.sketch.add(sd.value);
      } else if (payload.countDelta === 1 && Number.isFinite(payload.sumDelta)) {
        // Legacy WAL wrote full sketch snapshots; recover via the sample in sumDelta
        slot.sketch.add(payload.sumDelta);
      } else if (sd) {
        slot.sketch = SimpleSketch.mergeDelta(slot.sketch, sd);
      }
    }
  }

  /**
   * Apply one cold-path event (replay/backfill) by metric kind. Both the main
   * thread replay facade and the worker's replay handler use this so the two
   * paths cannot drift. Returns true if a series matched and was updated.
   */
  applyEvent(seriesKey, kind, ev) {
    const ts = ev.ts ?? Date.now();
    const value = ev.value ?? 1;
    if (kind === 'counter') {
      this.applyDelta(seriesKey, 'counter', ts, { sumDelta: value, countDelta: 1 });
    } else if (kind === 'histogram') {
      this.applyDelta(seriesKey, 'histogram', ts, {
        sumDelta: value,
        countDelta: 1,
        sketchDelta: SimpleSketch.sampleDelta(value)
      });
    } else if (kind === 'gauge') {
      this.applyDelta(seriesKey, 'gauge', ts, { last: value, ts });
    } else {
      return false;
    }
    return true;
  }

  /**
   * Hydrate absolute window state from durable storage (S4 active-window repair).
   * Never overwrite a non-empty in-memory slot — WAL replay is fresher than last flush.
   */
  hydrateWindow(seriesKey, windowStart, snap) {
    const series = this.registry.getSeriesByKey(seriesKey);
    if (!series || !snap) return;
    if (series.kind === 'gauge') return;
    const key = this._slotKey(series.id, windowStart);
    const existing = this.slots.get(key);
    if (existing && (existing.count || 0) > 0) return;
    const slot = this.getSlot(series.id, windowStart);
    slot.count = Number(snap.count) || 0;
    slot.sum = Number(snap.sum) || 0;
    slot.min = snap.min != null ? Number(snap.min) : slot.min;
    slot.max = snap.max != null ? Number(snap.max) : slot.max;
    slot.incomplete = snap.completeness && snap.completeness !== 'complete';
    slot.unrecoverable = snap.completeness === 'unrecoverable';
    if (snap.sketch) {
      slot.sketch = SimpleSketch.fromJSON(typeof snap.sketch === 'string' ? JSON.parse(snap.sketch) : snap.sketch);
    }
  }

  hydrateGauge(seriesKey, value, ts) {
    const series = this.registry.getSeriesByKey(seriesKey);
    if (!series || series.kind !== 'gauge') return;
    const existing = this.slots.get(this._gaugeKey(series.id));
    if (existing && existing.last != null && existing.ts != null && +new Date(ts) <= existing.ts) {
      return;
    }
    this.slots.set(this._gaugeKey(series.id), {
      kind: 'gauge',
      last: value,
      ts,
      incomplete: false
    });
  }

  getGauge(seriesId) {
    return this.slots.get(this._gaugeKey(seriesId)) || null;
  }

  listActiveWindows(level) {
    const out = [];
    for (const [key, slot] of this.slots.entries()) {
      if (key.startsWith('g:')) continue;
      const [seriesId, windowStart] = key.split(':');
      out.push({
        seriesId: Number(seriesId),
        windowStart: Number(windowStart),
        slot,
        level: level || this.timeWheel.activeLevel
      });
    }
    return out;
  }

  snapshotWindow(seriesId, windowStart) {
    const slot = this.slots.get(this._slotKey(seriesId, windowStart));
    if (!slot) return null;
    const series = this.registry.getSeriesById(seriesId);
    const incomplete = slot.incomplete || this.incompleteWindows.has(`${series.seriesKey}|${windowStart}`);
    if (slot.kind === 'counter' || slot.kind === 'histogram') {
      return {
        seriesKey: series.seriesKey,
        sum: slot.sum,
        count: slot.count,
        min: Number.isFinite(slot.min) ? slot.min : null,
        max: Number.isFinite(slot.max) ? slot.max : null,
        sketch: slot.sketch ? slot.sketch.toJSON() : null,
        completeness: slot.unrecoverable ? 'unrecoverable' : incomplete ? 'incomplete' : 'complete'
      };
    }
    return null;
  }

  /** Drop closed window slots older than `oldestWindowStart` (gauges kept). */
  evictBefore(oldestWindowStart) {
    for (const key of [...this.slots.keys()]) {
      if (key.startsWith('g:')) continue;
      const windowStart = Number(key.split(':')[1]);
      if (Number.isFinite(windowStart) && windowStart < oldestWindowStart) {
        this.slots.delete(key);
      }
    }
    for (const marker of [...this.incompleteWindows]) {
      const parts = marker.split('|');
      const ws = Number(parts[parts.length - 1]);
      if (Number.isFinite(ws) && ws < oldestWindowStart) this.incompleteWindows.delete(marker);
    }
  }
}

module.exports = { Aggregator, emptySlot };
