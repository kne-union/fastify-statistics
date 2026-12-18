/**
 * Engine self-observability (design §11).
 *
 * Counters/gauges are process-local and never enter WAL/rollup.
 * Business counter/histogram cumulative totals are kept here so the
 * Prometheus exporter can emit monotonic `_total`/`_sum` values even after
 * active window slots have been evicted.
 */
function createStats() {
  const counters = {
    events_accepted_total: 0,
    events_dropped_total: 0,
    late_events_total: 0,
    wal_corrupt_segments_total: 0,
    wal_replay_events_total: 0,
    gauge_stale_total: 0,
    gauge_provider_refresh_failures_total: 0,
    task_lease_expired_total: 0,
    cardinality_overflow_total: 0,
    shard_owner_changes_total: 0
  };
  const gauges = {
    ring_buffer_utilization: 0,
    wal_pending_bytes: 0,
    wal_fsync_duration_seconds: 0,
    flush_duration_seconds: 0,
    flush_batch_size: 0,
    startup_duration_seconds: 0,
    startup_watermark_lag_seconds: 0
  };
  const seriesTotals = new Map(); // seriesId -> { sum, count }

  return {
    inc(name, value = 1) {
      if (name in counters) counters[name] += Number(value) || 0;
    },
    set(name, value) {
      if (name in gauges) gauges[name] = Number(value) || 0;
    },
    addSeriesDelta(seriesId, kind, delta) {
      if (kind === 'gauge') return;
      let entry = seriesTotals.get(seriesId);
      if (!entry) {
        entry = { sum: 0, count: 0 };
        seriesTotals.set(seriesId, entry);
      }
      entry.sum += Number(delta?.sumDelta) || 0;
      entry.count += Number(delta?.countDelta) || 0;
    },
    getSeriesTotal(seriesId) {
      return seriesTotals.get(seriesId) || { sum: 0, count: 0 };
    },
    snapshot(registry) {
      return {
        ...counters,
        ...gauges,
        series_total: registry ? registry.listSeries().length : 0
      };
    },
    counters,
    gauges
  };
}

module.exports = { createStats };
