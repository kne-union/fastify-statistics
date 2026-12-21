class StatisticsError extends Error {
  constructor(code, message, details) {
    super(message);
    this.name = 'StatisticsError';
    this.code = code;
    if (details) this.details = details;
  }
}

const codes = {
  E_UNREGISTERED_SERIES: 'E_UNREGISTERED_SERIES',
  E_UNREGISTERED_METRIC: 'E_UNREGISTERED_METRIC',
  E_KIND_MISMATCH: 'E_KIND_MISMATCH',
  E_LABEL_NOT_ALLOWED: 'E_LABEL_NOT_ALLOWED',
  E_CARDINALITY_LIMIT: 'E_CARDINALITY_LIMIT',
  E_QUERY_RANGE_TOO_LARGE: 'E_QUERY_RANGE_TOO_LARGE',
  E_INVALID_QUERY: 'E_INVALID_QUERY',
  E_NOT_READY: 'E_NOT_READY',
  E_PROVIDER_INVALID: 'E_PROVIDER_INVALID',
  E_EVENT_ID_DEDUP_FULL: 'E_EVENT_ID_DEDUP_FULL',
  E_BACKFILL_OVERLAP: 'E_BACKFILL_OVERLAP',
  E_ROLLUP_LEASE_REQUIRED: 'E_ROLLUP_LEASE_REQUIRED'
};

function fail(code, message, details) {
  throw new StatisticsError(code, message, details);
}

module.exports = { StatisticsError, codes, fail };
