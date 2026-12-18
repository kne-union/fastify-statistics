const { fail, codes } = require('./errors');

async function fromPages(engine, options) {
  const { mode, metric, level = '1h', from, to, fetchPage, mapRow, rebuild = false, limit = 500 } = options;

  if (!fetchPage || !mapRow) fail(codes.E_UNREGISTERED_METRIC, 'fetchPage and mapRow required');
  engine.registry.getMetric(metric);
  const start = +new Date(from);
  const end = +new Date(to);
  if (!(end > start)) fail(codes.E_QUERY_RANGE_TOO_LARGE, 'invalid backfill range');

  if (engine.storage) {
    const overlap = await engine.storage.hasNonBackfillOverlap({
      level: mode === 'windows' ? level : '1m',
      from: start,
      to: end
    });
    if (overlap) {
      fail(codes.E_BACKFILL_OVERLAP, 'backfill range overlaps online instance data', {
        from: start,
        to: end
      });
    }
  }

  let cursor = null;
  let done = false;
  let imported = 0;

  while (!done) {
    const page = await fetchPage({ from: start, to: end, cursor, limit });
    const rows = page.rows || [];
    done = page.done === true || rows.length === 0;
    cursor = page.nextCursor;

    if (mode === 'windows') {
      const batch = [];
      for (const row of rows) {
        const mapped = mapRow(row);
        const series = engine.ensureSeries(metric, mapped.labels);
        batch.push({
          seriesKey: series.seriesKey,
          level,
          windowStart: +new Date(mapped.windowStart),
          atomicValues: mapped.atomicValues,
          completeness: mapped.completeness || 'complete',
          instanceId: engine.storage?.backfillInstanceId || 'backfill'
        });
      }
      if (batch.length && engine.importWindows) {
        await engine.importWindows(batch);
        imported += batch.length;
      }
    } else if (mode === 'events') {
      const bySeries = new Map();
      for (const row of rows) {
        const mapped = mapRow(row);
        const series = engine.ensureSeries(metric, mapped.labels);
        if (!bySeries.has(series.id)) bySeries.set(series.id, []);
        bySeries.get(series.id).push(mapped.event);
      }
      for (const [seriesId, events] of bySeries.entries()) {
        await engine.replay(seriesId, events);
        imported += events.length;
      }
    } else {
      fail(codes.E_KIND_MISMATCH, `unknown backfill mode: ${mode}`);
    }

    if (!page.nextCursor) done = true;
  }

  if (rebuild) {
    if (!engine.lease?.held) {
      const ok = await engine.lease?.tryAcquire();
      if (!ok) fail(codes.E_ROLLUP_LEASE_REQUIRED, 'rebuildRollup requires rollup lease');
    }
    await engine.rebuildRollup({ from: start, to: end });
  }

  return { imported, from: start, to: end, mode };
}

module.exports = { fromPages };
