const { fail, codes } = require('./errors');
const { normalizeLabels, buildSeriesKey } = require('./series-key');

const OVERFLOW_LABEL = '__overflow__';

class Registry {
  constructor(options = {}) {
    this.autoRegister = options.autoRegister === true;
    this.defaultCardinalityLimit = options.defaultCardinalityLimit ?? 2000;
    this.tenantGuard = options.tenantGuard || null;
    this.stats = options.stats || null;
    this.metrics = new Map();
    this.seriesByKey = new Map();
    this.seriesById = new Map();
    this.nextId = 1;
    this.rules = new Map();
  }

  register(def) {
    if (!def || !def.name || !def.kind) {
      fail(codes.E_UNREGISTERED_METRIC, 'register requires name and kind');
    }
    if (!['counter', 'gauge', 'histogram'].includes(def.kind)) {
      fail(codes.E_KIND_MISMATCH, `unsupported kind: ${def.kind}`);
    }
    // §2.4.1: provider is metric-level and must be an async function returning
    // { snapshotAt, values: [{ labels, value }] }. Fail fast at registration.
    if (def.provider != null) {
      if (typeof def.provider !== 'function' || def.provider.constructor.name !== 'AsyncFunction') {
        fail(codes.E_PROVIDER_INVALID, 'provider must be an async function', {
          metric: def.name
        });
      }
      if (def.kind !== 'gauge') {
        fail(codes.E_PROVIDER_INVALID, 'provider is only valid for gauge metrics', {
          metric: def.name
        });
      }
    }
    if (this.tenantGuard) {
      this.tenantGuard.assertCanRegisterMetric(this, def.namespace || null);
    }
    const metric = {
      name: def.name,
      kind: def.kind,
      labelNames: [...(def.labelNames || [])].sort(),
      unit: def.unit || null,
      semantics: def.semantics || null,
      derives: [...(def.derives || [])],
      forbidden: [...(def.forbidden || [])],
      staleness: def.staleness || '5m',
      provider: def.provider || null,
      persistence: def.persistence === 'memory' ? 'memory' : 'durable',
      cardinalityLimit: def.cardinalityLimit ?? this.defaultCardinalityLimit,
      critical: def.critical === true,
      deprecated: def.deprecated === true,
      namespace: def.namespace || null
    };
    this.metrics.set(metric.name, metric);
    return metric;
  }

  getMetric(name) {
    const metric = this.metrics.get(name);
    if (!metric) fail(codes.E_UNREGISTERED_METRIC, `metric not registered: ${name}`);
    return metric;
  }

  hasMetric(name) {
    return this.metrics.has(name);
  }

  registerRule(record, expr) {
    this.rules.set(record, expr);
  }

  getRule(name) {
    return this.rules.get(name) || null;
  }

  validateLabels(metric, labels) {
    const normalized = normalizeLabels(labels);
    for (const key of Object.keys(normalized)) {
      if (key === OVERFLOW_LABEL) continue;
      if (!metric.labelNames.includes(key)) {
        fail(codes.E_LABEL_NOT_ALLOWED, `label not allowed: ${key}`, { metric: metric.name });
      }
    }
    return normalized;
  }

  _countSeriesForMetric(metricName) {
    let n = 0;
    for (const s of this.seriesByKey.values()) {
      if (s.name === metricName && !s.overflow) n += 1;
    }
    return n;
  }

  registerSeries({ name, labels }) {
    const metric = this.getMetric(name);
    let normalized = this.validateLabels(metric, labels);
    let overflow = false;
    const count = this._countSeriesForMetric(name);
    if (count >= metric.cardinalityLimit) {
      overflow = true;
      normalized = { [OVERFLOW_LABEL]: '1' };
      this.stats?.inc('cardinality_overflow_total');
    }
    const seriesKey = buildSeriesKey(name, normalized);
    const existing = this.seriesByKey.get(seriesKey);
    if (existing) return existing;

    if (this.tenantGuard) {
      this.tenantGuard.assertCanRegisterSeries(this, metric.namespace || null);
    }

    const series = {
      id: this.nextId++,
      name,
      kind: metric.kind,
      labels: normalized,
      seriesKey,
      overflow,
      persistence: metric.persistence,
      critical: metric.critical,
      metric
    };
    this.seriesByKey.set(seriesKey, series);
    this.seriesById.set(series.id, series);
    return series;
  }

  ensureSeries(name, labels) {
    if (!this.hasMetric(name) && this.autoRegister) {
      this.register({ name, kind: 'counter', labelNames: Object.keys(labels || {}) });
    }
    return this.registerSeries({ name, labels });
  }

  getSeriesById(id) {
    const series = this.seriesById.get(id);
    if (!series) fail(codes.E_UNREGISTERED_SERIES, `series not registered: ${id}`);
    return series;
  }

  getSeriesByKey(seriesKey) {
    return this.seriesByKey.get(seriesKey) || null;
  }

  listMetrics() {
    return [...this.metrics.values()];
  }

  listSeries() {
    return [...this.seriesByKey.values()];
  }

  validateDerives() {
    for (const metric of this.metrics.values()) {
      for (const ruleName of metric.derives) {
        if (!this.rules.has(ruleName)) {
          fail(codes.E_UNREGISTERED_METRIC, `derive rule missing: ${ruleName}`, { metric: metric.name });
        }
      }
    }
  }
}

module.exports = { Registry, OVERFLOW_LABEL };
