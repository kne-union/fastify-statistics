const { fail, codes } = require('./errors');

/**
 * Multi-tenant / namespace quotas (P4).
 */
class TenantGuard {
  constructor(options = {}) {
    this.maxSeriesPerNamespace = options.maxSeriesPerNamespace ?? 5000;
    this.maxMetricsPerNamespace = options.maxMetricsPerNamespace ?? 200;
    this.enabled = options.multiTenant === true;
  }

  assertCanRegisterMetric(registry, namespace) {
    if (!this.enabled || namespace == null) return;
    let n = 0;
    for (const m of registry.listMetrics()) {
      if (m.namespace === namespace) n += 1;
    }
    if (n >= this.maxMetricsPerNamespace) {
      fail(codes.E_CARDINALITY_LIMIT, `namespace metric limit ${this.maxMetricsPerNamespace}`, {
        namespace
      });
    }
  }

  assertCanRegisterSeries(registry, namespace) {
    if (!this.enabled || namespace == null) return;
    let n = 0;
    for (const s of registry.listSeries()) {
      if (s.metric?.namespace === namespace) n += 1;
    }
    if (n >= this.maxSeriesPerNamespace) {
      fail(codes.E_CARDINALITY_LIMIT, `namespace series limit ${this.maxSeriesPerNamespace}`, {
        namespace
      });
    }
  }
}

module.exports = { TenantGuard };
