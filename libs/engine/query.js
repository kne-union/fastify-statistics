const { fail, codes } = require('./errors');
const { parseDurationMs, pickLevelForRange, normalizeLabels, nextWindowStart, truncateWindowStart, LEVEL_MS, LEVELS } = require('./series-key');
const { SimpleSketch } = require('./sketch');
const { evalExpr } = require('./rules');

function resultBase(extra = {}) {
  return {
    data: null,
    window: null,
    level: null,
    stale: false,
    completeness: 'complete',
    incompleteWindows: [],
    unrecoverableWindows: [],
    asOf: Date.now(),
    ...extra
  };
}

function resolveAt(at) {
  if (at == null || at === 'now') return null;
  if (typeof at === 'number' && Number.isFinite(at)) return at;
  if (at instanceof Date && Number.isFinite(at.getTime())) return at.getTime();
  const parsed = Date.parse(at);
  if (Number.isFinite(parsed)) return parsed;
  fail(codes.E_QUERY_RANGE_TOO_LARGE, 'invalid at timestamp', { at });
}

const completenessOf = collected => (collected.unrecoverableWindows.length ? 'unrecoverable' : collected.incompleteWindows.length ? 'incomplete' : 'complete');

const ATOMIC_QUERY_TYPES = new Set(['total', 'rate', 'quantile']);
const BATCH_QUERY_TYPES = new Set(['total', 'rate', 'quantile', 'current', 'derived']);

function batchLabelsKey(labels) {
  if (!labels || typeof labels !== 'object') return '';
  return Object.keys(labels)
    .sort()
    .map(k => `${k}=${String(labels[k])}`)
    .join('\u0001');
}

class QueryEngine {
  constructor({ registry, aggregator, storage, timeWheel, providerGate, stats }) {
    this.registry = registry;
    this.aggregator = aggregator;
    this.storage = storage;
    this.timeWheel = timeWheel;
    this.providerGate = providerGate || null;
    this.stats = stats || null;
  }

  /**
   * §2.4.1: one metric-level provider call refreshes all dimensions from one
   * snapshot. Invalid results and gate failures keep the previous value and
   * surface as `stale` — never fabricate a current state.
   */
  async _refreshFromProvider(metricName, metric) {
    try {
      const controller = new AbortController();
      const run = ({ signal }) => metric.provider({ signal });
      const provided = this.providerGate
        ? await this.providerGate.run(metricName, run)
        : await Promise.race([
            Promise.resolve().then(() => run({ signal: controller.signal })),
            new Promise((_, rej) =>
              setTimeout(() => {
                controller.abort();
                rej(Object.assign(new Error('provider timeout'), { code: 'E_PROVIDER_TIMEOUT' }));
              }, 200)
            )
          ]);
      if (!provided || typeof provided !== 'object' || !Number.isFinite(Number(provided.snapshotAt)) || !Array.isArray(provided.values)) {
        fail(codes.E_PROVIDER_INVALID, 'provider must return { snapshotAt, values }', {
          metric: metricName
        });
      }
      const values = provided.values.map(item => {
        if (!item || !item.labels || typeof item.labels !== 'object' || !Number.isFinite(Number(item.value))) {
          fail(codes.E_PROVIDER_INVALID, 'provider values require labels and finite value', {
            metric: metricName
          });
        }
        return { labels: normalizeLabels(item.labels), value: Number(item.value) };
      });
      const snapshotAt = Number(provided.snapshotAt);
      for (const item of values) {
        const series = this.registry.ensureSeries(metricName, item.labels);
        this.aggregator.set(series.id, item.value, snapshotAt);
      }
      return { snapshotAt, values };
    } catch (err) {
      this.stats?.inc('gauge_provider_refresh_failures_total');
      return null;
    }
  }

  _matchSeries(metricName, labels = {}, groupBy = []) {
    const metric = this.registry.getMetric(metricName);
    const wanted = labels || {};
    return this.registry.listSeries().filter(s => {
      if (s.name !== metricName) return false;
      for (const [k, v] of Object.entries(wanted)) {
        if (String(s.labels[k]) !== String(v)) return false;
      }
      return true;
    });
  }

  async current({ metric, labels, at = 'now' }) {
    const m = this.registry.getMetric(metric);
    if (m.kind !== 'gauge') {
      fail(codes.E_KIND_MISMATCH, 'current() requires gauge; use rate|total', { kind: m.kind });
    }
    const atMs = resolveAt(at);
    const nowMs = atMs ?? Date.now();
    const stalenessMs = parseDurationMs(m.staleness, 5 * 60 * 1000);
    let seriesList = this._matchSeries(metric, labels);
    let snapshotAt = null;

    // Historical `at` reads must not trigger a provider refresh (providers only
    // expose the present state); they select the newest sample <= at.
    const needsRefresh =
      atMs == null &&
      (!seriesList.length ||
        seriesList.some(s => {
          const mem = this.aggregator.getGauge(s.id);
          return !mem || nowMs - mem.ts > stalenessMs;
        }));
    if (needsRefresh && m.provider) {
      const refreshed = await this._refreshFromProvider(metric, m);
      if (refreshed) {
        snapshotAt = refreshed.snapshotAt;
        seriesList = this._matchSeries(metric, labels);
      }
    }

    if (!seriesList.length) {
      this.stats?.inc('gauge_stale_total');
      return resultBase({ data: null, completeness: 'complete', stale: true, asOf: nowMs });
    }

    // Pick the latest snapshot per series across memory / storage / instances
    // that is not newer than the requested `at` cutoff.
    let best = null;
    const values = [];
    for (const s of seriesList) {
      let candidate = null;
      const mem = this.aggregator.getGauge(s.id);
      if (mem && (atMs == null || mem.ts <= atMs) && (!candidate || mem.ts >= candidate.ts)) {
        candidate = { value: mem.last, ts: mem.ts, seriesKey: s.seriesKey, seriesId: s.id };
      }
      if (this.storage) {
        const row = await this.storage.getGauge(s.seriesKey);
        if (row) {
          const ts = +new Date(row.ts);
          if ((atMs == null || ts <= atMs) && (!candidate || ts >= candidate.ts)) {
            candidate = { value: row.value, ts, seriesKey: s.seriesKey, seriesId: s.id };
          }
        }
      }
      if (!candidate) continue;
      values.push({
        labels: s.labels,
        value: candidate.value,
        ts: candidate.ts,
        seriesKey: s.seriesKey
      });
      if (!best || candidate.ts >= best.ts) best = candidate;
    }

    const stale = !best || nowMs - best.ts > stalenessMs;
    if (stale) this.stats?.inc('gauge_stale_total');
    // One series → scalar (backwards compatible). Multiple dimensions → keyed
    // object plus `values`, all sharing the provider's snapshotAt.
    let data = null;
    if (best) {
      if (seriesList.length === 1) {
        data = best.value;
      } else {
        data = {};
        for (const v of values) data[v.seriesKey] = v.value;
      }
    }
    return resultBase({
      data,
      values,
      snapshotAt,
      stale,
      asOf: best ? best.ts : nowMs,
      completeness: 'complete'
    });
  }

  _validateRange(from, to) {
    const start = +new Date(from);
    const end = +new Date(to);
    if (!(end > start)) fail(codes.E_QUERY_RANGE_TOO_LARGE, 'invalid range');
    if (end - start > 3 * 365 * LEVEL_MS['1d']) {
      fail(codes.E_QUERY_RANGE_TOO_LARGE, 'range too large');
    }
    return { start, end };
  }

  // Snapshot active in-memory windows once; callers filter by series and range.
  _snapshotActiveWindows(seriesIds = null) {
    const snapshots = [];
    for (const item of this.aggregator.listActiveWindows()) {
      if (seriesIds && !seriesIds.has(item.seriesId)) continue;
      const snap = this.aggregator.snapshotWindow(item.seriesId, item.windowStart);
      if (snap) snapshots.push({ seriesId: item.seriesId, windowStart: item.windowStart, snap });
    }
    return snapshots;
  }

  _memoryEntriesFor(seriesList, start, end, activeSnapshots) {
    const byId = new Map(seriesList.map(s => [s.id, s]));
    const entries = [];
    for (const item of activeSnapshots) {
      const s = byId.get(item.seriesId);
      if (!s || item.windowStart < start || item.windowStart >= end) continue;
      entries.push({ seriesKey: s.seriesKey, windowStart: item.windowStart, snap: item.snap });
    }
    return entries;
  }

  // Fallback across levels when the picked level has no rows for this request
  // (e.g. backfill wrote 1h while the picker chose 1m).
  async _fallbackStorageRows({ seriesList, level, start, end }) {
    const seriesKeys = seriesList.map(s => s.seriesKey);
    for (const alt of LEVELS) {
      if (alt === level) continue;
      const rows = await this.storage.queryWindows({ seriesKeys, level: alt, from: start, to: end });
      if (rows.length) return { rows: this.storage.mergeRows(rows), level: alt };
    }
    return { rows: [], level };
  }

  async _queryStorageRows({ seriesList, level, start, end }) {
    if (!this.storage || !seriesList.length) return { rows: [], level };
    const seriesKeys = seriesList.map(s => s.seriesKey);
    const rows = await this.storage.queryWindows({ seriesKeys, level, from: start, to: end });
    if (!rows.length) return this._fallbackStorageRows({ seriesList, level, start, end });
    return { rows: this.storage.mergeRows(rows), level };
  }

  // Batch fallback: resolve every plan that missed its picked level with one
  // range read per candidate level (instead of one read per plan). Plans are
  // assigned rows by their own [start, end) and series keys; a plan leaves the
  // pending set at the first level that has rows for it, matching single-query
  // fallback semantics. This bounds I/O to at most 6 reads for the whole batch.
  async _fallbackStorageRowsBatch({ plans }) {
    if (!plans.length) return;
    const pending = new Set(plans);
    for (const alt of LEVELS) {
      const targets = [...pending].filter(p => p.level !== alt);
      if (!targets.length) continue;
      const keys = new Set();
      let minStart = Infinity;
      let maxEnd = -Infinity;
      for (const p of targets) {
        for (const s of p.seriesList) keys.add(s.seriesKey);
        if (p.start < minStart) minStart = p.start;
        if (p.end > maxEnd) maxEnd = p.end;
      }
      const rows = await this.storage.queryWindows({ seriesKeys: [...keys], level: alt, from: minStart, to: maxEnd });
      const bySeries = new Map();
      for (const row of rows.length ? this.storage.mergeRows(rows) : []) {
        if (!bySeries.has(row.seriesKey)) bySeries.set(row.seriesKey, []);
        bySeries.get(row.seriesKey).push(row);
      }
      for (const p of targets) {
        const planKeys = new Set(p.seriesList.map(s => s.seriesKey));
        const stored = [];
        for (const seriesKey of planKeys) {
          for (const row of bySeries.get(seriesKey) || []) {
            if (row.windowStart >= p.start && row.windowStart < p.end) stored.push(row);
          }
        }
        if (stored.length) {
          p.stored = stored;
          p.storageLevel = alt;
          pending.delete(p);
        }
      }
      if (!pending.size) break;
    }
  }

  /**
   * Collect per-series atomic values once for total/rate/quantile.
   * Deduplication covers both exact window keys and coarse stored buckets that
   * contain active 1m memory windows, so cross-level fallback cannot double count.
   */
  async _collectAtomic({ metric, from, to, labels }) {
    const { start, end } = this._validateRange(from, to);
    const level = pickLevelForRange(start, end);
    const seriesList = this._matchSeries(metric, labels);
    const activeSnapshots = this._snapshotActiveWindows(new Set(seriesList.map(s => s.id)));
    const memEntries = this._memoryEntriesFor(seriesList, start, end, activeSnapshots);
    const { rows: stored, level: storageLevel } = await this._queryStorageRows({ seriesList, level, start, end });
    return this._tallyAtomic({ start, end, seriesList, memEntries, stored, storageLevel });
  }

  _tallyAtomic({ start, end, seriesList, memEntries, stored, storageLevel }) {
    const states = new Map();
    for (const s of seriesList) {
      states.set(s.seriesKey, {
        series: s,
        sum: 0,
        count: 0,
        completeMs: 0,
        sketch: null,
        incomplete: new Set(),
        unrecoverable: new Set()
      });
    }
    const overlapMs = (ws, windowLevel) => {
      const wEnd = nextWindowStart(ws, windowLevel);
      return Math.max(0, Math.min(wEnd, end) - Math.max(ws, start));
    };

    const memExactKeys = new Set(memEntries.map(entry => `${entry.seriesKey}|${entry.windowStart}`));
    const storedRanges = new Map();
    for (const row of stored) {
      const rangeStart = row.windowStart;
      const rangeEnd = nextWindowStart(rangeStart, storageLevel);
      if (!storedRanges.has(row.seriesKey)) storedRanges.set(row.seriesKey, []);
      storedRanges.get(row.seriesKey).push({
        start: rangeStart,
        end: rangeEnd,
        key: `${row.seriesKey}|${rangeStart}`
      });
    }

    for (const entry of memEntries) {
      const state = states.get(entry.seriesKey);
      if (!state) continue;
      const key = `${entry.seriesKey}|${entry.windowStart}`;
      // Same-window rows are stale after a later in-memory delta: memory wins.
      const covered = (storedRanges.get(entry.seriesKey) || []).some(r => r.key !== key && entry.windowStart >= r.start && entry.windowStart < r.end);
      if (covered) continue; // already included in the coarse stored bucket
      if (entry.snap.completeness !== 'complete') {
        state.incomplete.add(key);
        if (entry.snap.completeness === 'unrecoverable') state.unrecoverable.add(key);
        continue;
      }
      state.sum += entry.snap.sum;
      state.count += entry.snap.count;
      // Memory slots are always stored at timeWheel.activeLevel — never at the
      // coarser level picked for storage (using `level` here inflated rate's
      // denominator whenever the picker chose 5m+ for a long window).
      state.completeMs += overlapMs(entry.windowStart, this.timeWheel.activeLevel);
      if (entry.snap.sketch) {
        const part = SimpleSketch.fromJSON(typeof entry.snap.sketch === 'string' ? JSON.parse(entry.snap.sketch) : entry.snap.sketch);
        state.sketch = state.sketch ? state.sketch.merge(part) : part;
      }
    }

    for (const row of stored) {
      const state = states.get(row.seriesKey);
      if (!state) continue;
      const key = `${row.seriesKey}|${row.windowStart}`;
      if (memExactKeys.has(key)) continue;
      if (row.completeness !== 'complete') {
        state.incomplete.add(key);
        if (row.completeness === 'unrecoverable') state.unrecoverable.add(key);
        continue;
      }
      state.sum += Number(row.sum) || 0;
      state.count += Number(row.count) || 0;
      state.completeMs += overlapMs(row.windowStart, storageLevel);
      if (row.sketch) {
        const part = row.sketch instanceof SimpleSketch ? row.sketch : SimpleSketch.fromJSON(row.sketch);
        state.sketch = state.sketch ? state.sketch.merge(part) : part;
      }
    }

    const incompleteWindows = [];
    const unrecoverableWindows = [];
    let count = 0;
    for (const state of states.values()) {
      incompleteWindows.push(...state.incomplete);
      unrecoverableWindows.push(...state.unrecoverable);
      count += state.count;
    }
    const result = {
      states,
      incompleteWindows: [...new Set(incompleteWindows)],
      unrecoverableWindows: [...new Set(unrecoverableWindows)],
      count,
      level: storageLevel,
      start,
      end
    };
    result.completeness = completenessOf(result);
    return result;
  }

  _groupKey(series, groupBy) {
    return groupBy.map(k => series.labels[k]).join('|');
  }

  _formatRate(collected, { groupBy } = {}) {
    const seriesRates = [...collected.states.values()].map(state => ({
      state,
      value: state.completeMs > 0 ? state.sum / (state.completeMs / 1000) : 0
    }));
    const sawComplete = seriesRates.some(x => x.state.completeMs > 0);
    let data = null;
    if (sawComplete) {
      if (groupBy?.length) {
        data = {};
        for (const { state, value } of seriesRates) {
          const key = this._groupKey(state.series, groupBy);
          data[key] = (data[key] || 0) + value;
        }
      } else {
        // §9: per-series rate first, then sum across series.
        data = seriesRates.reduce((acc, x) => acc + x.value, 0);
      }
    }
    return resultBase({
      data,
      window: { start: collected.start, end: collected.end },
      level: collected.level,
      completeness: collected.completeness,
      incompleteWindows: collected.incompleteWindows,
      unrecoverableWindows: collected.unrecoverableWindows,
      _count: collected.count
    });
  }

  _formatTotal(collected, { groupBy, timezone } = {}) {
    const states = [...collected.states.values()];
    let data = states.reduce((acc, s) => acc + s.sum, 0);
    if (groupBy?.length) {
      data = {};
      for (const state of states) {
        const key = this._groupKey(state.series, groupBy);
        data[key] = (data[key] || 0) + state.sum;
      }
    }
    return resultBase({
      data,
      window: { start: collected.start, end: collected.end },
      level: collected.level,
      completeness: collected.completeness,
      incompleteWindows: collected.incompleteWindows,
      unrecoverableWindows: collected.unrecoverableWindows,
      asOf: Date.now(),
      timezone: timezone || null,
      _count: collected.count
    });
  }

  _formatQuantile(collected, { q = 0.99 } = {}) {
    let sketch = new SimpleSketch();
    for (const state of collected.states.values()) {
      if (state.sketch) sketch = sketch.merge(state.sketch);
    }
    return resultBase({
      data: sketch.quantile(q),
      window: { start: collected.start, end: collected.end },
      level: collected.level,
      completeness: collected.completeness,
      incompleteWindows: collected.incompleteWindows,
      unrecoverableWindows: collected.unrecoverableWindows
    });
  }

  async rate({ metric, window = '5m', labels, groupBy }) {
    const m = this.registry.getMetric(metric);
    if (m.kind === 'gauge') {
      fail(codes.E_KIND_MISMATCH, 'rate() cannot be used on gauge; use current()', { kind: m.kind });
    }
    const winMs = parseDurationMs(window, 5 * 60 * 1000);
    const to = Date.now();
    const from = to - winMs;
    const collected = await this._collectAtomic({ metric, from, to, labels });
    return this._formatRate(collected, { groupBy });
  }

  async total({ metric, from, to, labels, groupBy, timezone }) {
    const m = this.registry.getMetric(metric);
    if (m.kind === 'gauge') {
      fail(codes.E_KIND_MISMATCH, 'total() requires counter/histogram', { kind: m.kind });
    }
    const collected = await this._collectAtomic({ metric, from, to, labels });
    return this._formatTotal(collected, { groupBy, timezone });
  }

  async quantile({ metric, q = 0.99, window = '1h', labels }) {
    const m = this.registry.getMetric(metric);
    if (m.kind !== 'histogram') {
      fail(codes.E_KIND_MISMATCH, 'quantile() requires histogram', { kind: m.kind });
    }
    const winMs = parseDurationMs(window, 60 * 60 * 1000);
    const to = Date.now();
    const from = to - winMs;
    const collected = await this._collectAtomic({ metric, from, to, labels });
    return this._formatQuantile(collected, { q });
  }

  /**
   * Batch query: validate every request first, then execute atomic queries
   * (total/rate/quantile) with shared series matching, one memory snapshot and
   * one storage range read per picked level. current/derived run in request order.
   * Returns results aligned with `requests` (same shape as the single-call APIs).
   */
  async batch(requests) {
    if (!Array.isArray(requests)) {
      fail(codes.E_INVALID_QUERY, 'batch() requires an array of query requests');
    }
    if (!requests.length) return [];

    const now = Date.now();
    const plans = requests.map((item, index) => {
      if (!item || typeof item !== 'object' || Array.isArray(item)) {
        fail(codes.E_INVALID_QUERY, 'invalid batch query request', { index });
      }
      const type = item.type || 'total';
      if (!BATCH_QUERY_TYPES.has(type)) {
        fail(codes.E_INVALID_QUERY, `unsupported batch query type: ${type}`, { index });
      }
      if (ATOMIC_QUERY_TYPES.has(type)) {
        const m = this.registry.getMetric(item.metric);
        if (type === 'quantile' && m.kind !== 'histogram') {
          fail(codes.E_KIND_MISMATCH, 'quantile() requires histogram', { kind: m.kind });
        }
        if (type !== 'quantile' && m.kind === 'gauge') {
          const message = type === 'rate' ? 'rate() cannot be used on gauge; use current()' : 'total() requires counter/histogram';
          fail(codes.E_KIND_MISMATCH, message, { kind: m.kind });
        }
        let from = item.from;
        let to = item.to;
        if (type === 'rate') {
          const winMs = parseDurationMs(item.window, 5 * 60 * 1000);
          to = now;
          from = now - winMs;
        } else if (type === 'quantile') {
          const winMs = parseDurationMs(item.window, 60 * 60 * 1000);
          to = now;
          from = now - winMs;
        }
        const { start, end } = this._validateRange(from, to);
        return {
          index,
          type,
          metric: item.metric,
          labels: item.labels,
          groupBy: item.groupBy,
          timezone: item.timezone,
          q: item.q,
          start,
          end,
          level: pickLevelForRange(start, end)
        };
      }
      if (type === 'current') {
        const m = this.registry.getMetric(item.metric);
        if (m.kind !== 'gauge') {
          fail(codes.E_KIND_MISMATCH, 'current() requires gauge; use rate|total', { kind: m.kind });
        }
        resolveAt(item.at != null ? item.at : 'now');
        return { index, type, raw: item };
      }
      if (!this.registry.getRule(item.metric)) {
        fail(codes.E_UNREGISTERED_METRIC, `derived rule not found: ${item.metric}`);
      }
      return { index, type, raw: item };
    });

    const atomicPlans = plans.filter(plan => ATOMIC_QUERY_TYPES.has(plan.type));

    // Share series matching per (metric, labels filter).
    const seriesCache = new Map();
    for (const plan of atomicPlans) {
      const key = `${plan.metric}\u0002${batchLabelsKey(plan.labels)}`;
      if (!seriesCache.has(key)) seriesCache.set(key, this._matchSeries(plan.metric, plan.labels));
      plan.seriesList = seriesCache.get(key);
    }

    // One memory snapshot for the whole batch.
    const seriesIds = new Set();
    for (const plan of atomicPlans) {
      for (const s of plan.seriesList) seriesIds.add(s.id);
    }
    const activeSnapshots = atomicPlans.length ? this._snapshotActiveWindows(seriesIds) : [];
    for (const plan of atomicPlans) {
      plan.memEntries = this._memoryEntriesFor(plan.seriesList, plan.start, plan.end, activeSnapshots);
    }

    // One storage range read per picked level, shared across requests/series.
    if (this.storage) {
      const levelGroups = new Map();
      for (const plan of atomicPlans) {
        if (!plan.seriesList.length) continue;
        if (!levelGroups.has(plan.level)) levelGroups.set(plan.level, []);
        levelGroups.get(plan.level).push(plan);
      }
      for (const [level, group] of levelGroups) {
        const keys = new Set();
        let minStart = Infinity;
        let maxEnd = -Infinity;
        for (const plan of group) {
          for (const s of plan.seriesList) keys.add(s.seriesKey);
          if (plan.start < minStart) minStart = plan.start;
          if (plan.end > maxEnd) maxEnd = plan.end;
        }
        const rows = await this.storage.queryWindows({ seriesKeys: [...keys], level, from: minStart, to: maxEnd });
        const bySeries = new Map();
        for (const row of rows.length ? this.storage.mergeRows(rows) : []) {
          if (!bySeries.has(row.seriesKey)) bySeries.set(row.seriesKey, []);
          bySeries.get(row.seriesKey).push(row);
        }
        for (const plan of group) {
          const planKeys = new Set(plan.seriesList.map(s => s.seriesKey));
          const stored = [];
          for (const seriesKey of planKeys) {
            for (const row of bySeries.get(seriesKey) || []) {
              if (row.windowStart >= plan.start && row.windowStart < plan.end) stored.push(row);
            }
          }
          plan.storageLevel = level;
          plan.stored = stored;
        }
      }
      // Cross-level fallback is batched: instead of one read-per-plan-per-level,
      // collect all plans that missed their picked level and resolve them with
      // one shared range read per candidate level.
      const missed = atomicPlans.filter(p => p.seriesList.length && p.stored && !p.stored.length);
      await this._fallbackStorageRowsBatch({ plans: missed });
    }
    for (const plan of atomicPlans) {
      if (!plan.stored) {
        plan.stored = [];
        plan.storageLevel = plan.level;
      }
    }

    const results = new Array(plans.length);
    for (const plan of atomicPlans) {
      const collected = this._tallyAtomic({
        start: plan.start,
        end: plan.end,
        seriesList: plan.seriesList,
        memEntries: plan.memEntries,
        stored: plan.stored,
        storageLevel: plan.storageLevel
      });
      if (plan.type === 'total') results[plan.index] = this._formatTotal(collected, plan);
      else if (plan.type === 'rate') results[plan.index] = this._formatRate(collected, plan);
      else results[plan.index] = this._formatQuantile(collected, plan);
    }
    for (const plan of plans) {
      if (plan.type === 'current') results[plan.index] = await this.current(plan.raw);
      else if (plan.type === 'derived') results[plan.index] = await this.derived(plan.raw);
    }
    return results;
  }

  /**
   * Read pre-aggregated rollup buckets of one level in [from, to) with a single
   * storage read and tally each bucket on its own. This is the "split into time
   * units and add the units up" path: callers needing a per-hour/per-day
   * breakdown over a long range use this instead of one total() per window,
   * which would otherwise build tens of thousands of request objects.
   * Returns [{ windowStart, data, _count, completeness, ... }] sorted by time.
   */
  async buckets({ metric, from, to, level, labels, groupBy }) {
    const m = this.registry.getMetric(metric);
    if (m.kind === 'gauge') {
      fail(codes.E_KIND_MISMATCH, 'buckets() requires counter/histogram', { kind: m.kind });
    }
    const { start, end } = this._validateRange(from, to);
    const bucketLevel = level || pickLevelForRange(start, end);
    if (!LEVEL_MS[bucketLevel]) fail(codes.E_INVALID_QUERY, `unsupported bucket level: ${bucketLevel}`);
    const seriesList = this._matchSeries(metric, labels);
    if (!seriesList.length) return [];
    const seriesKeys = seriesList.map(s => s.seriesKey);

    // Read every level at or above the bucket level in one pass per level, plus
    // one memory snapshot. Fresh data may still live in 1m memory/fine rollups
    // that have not been rolled up to `bucketLevel` yet; coarse rows win, finer
    // rows fill the gaps so no window is double counted or silently dropped.
    const levels = LEVELS.filter(l => LEVEL_MS[l] <= LEVEL_MS[bucketLevel]);
    const rowsByLevel = new Map();
    if (this.storage) {
      for (const lvl of levels) {
        const rows = await this.storage.queryWindows({ seriesKeys, level: lvl, from: start, to: end });
        rowsByLevel.set(lvl, rows.length ? this.storage.mergeRows(rows) : []);
      }
    }
    const activeSnapshots = this._snapshotActiveWindows(new Set(seriesList.map(s => s.id)));

    const bucketStarts = new Set();
    for (const [lvl, rows] of rowsByLevel) {
      for (const row of rows) bucketStarts.add(truncateWindowStart(row.windowStart, bucketLevel));
    }
    for (const item of activeSnapshots) {
      const ws = truncateWindowStart(item.windowStart, bucketLevel);
      if (ws >= start && ws < end) bucketStarts.add(ws);
    }

    const byId = new Map(seriesList.map(s => [s.id, s]));
    const out = [];
    for (const bucketStart of [...bucketStarts].sort((a, b) => a - b)) {
      const bucketEnd = Math.min(nextWindowStart(bucketStart, bucketLevel), end);
      // Candidate units from coarse to fine; a unit covered by a coarser one is
      // skipped, mirroring _tallyAtomic's cross-level dedup semantics.
      const candidates = [];
      for (const lvl of [...levels].reverse()) {
        for (const row of rowsByLevel.get(lvl) || []) {
          const ws = row.windowStart;
          if (ws >= bucketStart && ws < bucketEnd) candidates.push({ seriesKey: row.seriesKey, windowStart: ws, level: lvl, row });
        }
      }
      for (const item of activeSnapshots) {
        if (item.windowStart >= bucketStart && item.windowStart < bucketEnd) {
          const s = byId.get(item.seriesId);
          if (s) candidates.push({ seriesKey: s.seriesKey, windowStart: item.windowStart, level: this.timeWheel.activeLevel, snap: item.snap });
        }
      }
      const collected = this._tallyBucketUnits({ bucketStart, bucketEnd, seriesList, candidates });
      out.push({ windowStart: bucketStart, ...this._formatTotal(collected, { groupBy }) });
    }
    return out;
  }

  _tallyBucketUnits({ bucketStart, bucketEnd, seriesList, candidates }) {
    const states = new Map();
    for (const s of seriesList) {
      states.set(s.seriesKey, { series: s, sum: 0, count: 0, completeMs: 0, incomplete: new Set(), unrecoverable: new Set() });
    }
    const overlapMs = (ws, windowLevel) => {
      const wEnd = nextWindowStart(ws, windowLevel);
      return Math.max(0, Math.min(wEnd, bucketEnd) - Math.max(ws, bucketStart));
    };
    const covered = new Map(); // seriesKey -> [{ start, end, level }]
    const isCovered = (seriesKey, c) => (covered.get(seriesKey) || []).some(r => r.level !== c.level && LEVEL_MS[r.level] > LEVEL_MS[c.level] && c.windowStart >= r.start && c.windowStart < r.end);

    // Coarse levels first (candidates already ordered), so finer units inside a
    // strictly coarser window of the SAME series are dropped, not double counted.
    for (const c of candidates) {
      if (isCovered(c.seriesKey, c)) continue;
      if (!covered.has(c.seriesKey)) covered.set(c.seriesKey, []);
      covered.get(c.seriesKey).push({ start: c.windowStart, end: nextWindowStart(c.windowStart, c.level), level: c.level });
      const state = states.get(c.seriesKey);
      if (!state) continue;
      const unit = c.row || c.snap;
      const completeness = unit.completeness || 'complete';
      if (completeness !== 'complete') {
        const key = `${c.seriesKey}|${c.windowStart}`;
        state.incomplete.add(key);
        if (completeness === 'unrecoverable') state.unrecoverable.add(key);
        continue;
      }
      state.sum += Number(unit.sum) || 0;
      state.count += Number(unit.count) || 0;
      state.completeMs += overlapMs(c.windowStart, c.level);
    }

    const incompleteWindows = [];
    const unrecoverableWindows = [];
    let count = 0;
    for (const state of states.values()) {
      incompleteWindows.push(...state.incomplete);
      unrecoverableWindows.push(...state.unrecoverable);
      count += state.count;
    }
    const result = {
      states,
      incompleteWindows: [...new Set(incompleteWindows)],
      unrecoverableWindows: [...new Set(unrecoverableWindows)],
      count,
      level: null,
      start: bucketStart,
      end: bucketEnd
    };
    result.completeness = completenessOf(result);
    return result;
  }

  async derived({ metric, from, to }) {
    const expr = this.registry.getRule(metric);
    if (!expr) fail(codes.E_UNREGISTERED_METRIC, `derived rule not found: ${metric}`);
    return evalExpr(expr, { query: this, from, to });
  }
}

module.exports = { QueryEngine, resultBase };
