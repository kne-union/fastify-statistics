const { normalizeLabels } = require('./series-key');

function escapeLabel(value) {
  return String(value).replace(/\\/g, '\\\\').replace(/\n/g, '\\n').replace(/"/g, '\\"');
}

function formatLabels(labels) {
  const entries = Object.entries(normalizeLabels(labels));
  if (!entries.length) return '';
  return `{${entries.map(([k, v]) => `${k}="${escapeLabel(v)}"`).join(',')}}`;
}

// Prometheus metric names cannot contain dots; v2 semantic names often do.
function promName(name) {
  return String(name).replace(/[^a-zA-Z0-9_:]/g, '_');
}

const SELF_METRICS = {
  events_accepted_total: 'counter',
  events_dropped_total: 'counter',
  late_events_total: 'counter',
  wal_corrupt_segments_total: 'counter',
  wal_replay_events_total: 'counter',
  gauge_stale_total: 'counter',
  gauge_provider_refresh_failures_total: 'counter',
  task_lease_expired_total: 'counter',
  cardinality_overflow_total: 'counter',
  shard_owner_changes_total: 'counter',
  ring_buffer_utilization: 'gauge',
  wal_pending_bytes: 'gauge',
  wal_fsync_duration_seconds: 'gauge',
  flush_duration_seconds: 'gauge',
  flush_batch_size: 'gauge',
  startup_duration_seconds: 'gauge',
  startup_watermark_lag_seconds: 'gauge',
  series_total: 'gauge'
};

function renderPrometheus(registry, aggregator, instanceId, stats, timeWheel) {
  const lines = [];

  for (const series of registry.listSeries()) {
    const labels = { ...series.labels, instance: instanceId };
    if (series.kind === 'counter') {
      const name = `${promName(series.name).replace(/_total$/, '')}_total`;
      const total = stats?.getSeriesTotal(series.id).sum || 0;
      lines.push(`# TYPE ${name} counter`);
      lines.push(`${name}${formatLabels(labels)} ${total}`);
    } else if (series.kind === 'gauge') {
      const g = aggregator.getGauge(series.id);
      if (!g || g.last == null) continue;
      const name = promName(series.name);
      lines.push(`# TYPE ${name} gauge`);
      lines.push(`${name}${formatLabels(labels)} ${g.last}`);
    } else if (series.kind === 'histogram') {
      const base = promName(series.name).replace(/_count$|_sum$/, '');
      const totals = stats?.getSeriesTotal(series.id) || { sum: 0, count: 0 };
      lines.push(`# TYPE ${base} histogram`);
      lines.push(`${base}_count${formatLabels(labels)} ${totals.count}`);
      lines.push(`${base}_sum${formatLabels(labels)} ${totals.sum}`);
    }
  }

  if (stats) {
    const snapshot = stats.snapshot(registry);
    if (timeWheel) snapshot.late_events_total = timeWheel.lateEvents || 0;
    for (const [name, type] of Object.entries(SELF_METRICS)) {
      if (!(name in snapshot)) continue;
      lines.push(`# TYPE statistics_${name} ${type}`);
      lines.push(`statistics_${name}{instance="${escapeLabel(instanceId)}"} ${snapshot[name]}`);
    }
  }
  return `${lines.join('\n')}\n`;
}

module.exports = { renderPrometheus, formatLabels, promName };
