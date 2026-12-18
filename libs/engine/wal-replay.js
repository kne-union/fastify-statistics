/**
 * Bounded WAL replay — single source of truth for S1 recovery.
 *
 * Used by both the main-thread bootstrap (S1) and the worker-exclusive startup
 * so the two threading models recover the exact same way. Keeping this in one
 * place avoids the classic drift where one path applies deltas and the other
 * silently skips them (the "worker has no replay" bug).
 *
 * Contract:
 *  - reads records with seq > checkpointSequence (durable checkpoint wins)
 *  - preferNewest keeps the active windows alive when capped (pile-up safe)
 *  - applies every record via aggregator.applyDelta (event-time windowing)
 *  - advances checkpoint to the max applied seq, persisted to disk ONLY when
 *    `persistCheckpoint` is true. When there is no durable storage the WAL is
 *    the sole persistence layer: persisting the checkpoint here would make the
 *    next boot skip every record (`readAfter(checkpoint)`) while the values
 *    only lived in memory — a silent, permanent loss after a second restart.
 *  - corrupt / truncated → degraded + markUnrecoverable, never silently complete
 */
async function replayWalInto({ wal, aggregator, timeWheel, checkpointSequence = 0, maxRecords = 100000, maxBytes = 64 * 1024 * 1024, persistCheckpoint = true, log } = {}) {
  const out = {
    applied: 0,
    checkpointSequence: Math.max(checkpointSequence || 0, 0),
    degraded: false,
    truncated: false,
    corruptWindows: [],
    corruptSegments: 0,
    skippedWindows: [],
    incompleteWindows: []
  };
  if (!wal) return out;

  // Durable checkpoint is authoritative; never replay below it. But when the
  // caller disables checkpoint persistence (WAL-only mode), ignore the on-disk
  // checkpoint too — otherwise a stale checkpoint from an earlier durable
  // config would still hide WAL records on this boot.
  const diskCp = persistCheckpoint ? wal.checkpointSequence || 0 : 0;
  out.checkpointSequence = persistCheckpoint ? Math.max(out.checkpointSequence, diskCp) : 0;

  const result = await wal.readAfter(out.checkpointSequence, {
    maxRecords,
    maxBytes,
    preferNewest: true
  });
  out.truncated = !!result.truncated;
  out.corruptSegments = wal.corruptSegments || 0;

  // Bounded replay keeps newest records so active windows survive; the skipped
  // older windows are data gaps and must be visible as unrecoverable.
  const markUnrecoverable = (seriesKey, ts) => {
    const ws = timeWheel.windowStart(ts);
    aggregator.markUnrecoverable(seriesKey, ws);
    const marker = `${seriesKey}|${ws}`;
    if (!out.incompleteWindows.includes(marker)) out.incompleteWindows.push(marker);
  };
  for (const skipped of result.skipped || []) {
    markUnrecoverable(skipped.seriesKey, skipped.ts);
  }

  for (const rec of result.records) {
    try {
      aggregator.applyDelta(rec.seriesKey, rec.kind, rec.ts, rec.payload);
      // Only advance the reported checkpoint when it is durable. In WAL-only
      // mode every boot must replay from seq 0; reporting a higher checkpoint
      // would let callers skip records that live nowhere but this WAL.
      if (persistCheckpoint) {
        out.checkpointSequence = Math.max(out.checkpointSequence, rec.seq);
      }
      out.applied += 1;
    } catch (err) {
      out.degraded = true;
      const ws = timeWheel.windowStart(rec.ts);
      aggregator.markUnrecoverable(rec.seriesKey, ws);
      out.incompleteWindows.push(`${rec.seriesKey}|${ws}`);
    }
  }

  if (out.truncated || wal.corruptSegments > 0) {
    out.degraded = true;
    for (const w of result.corruptWindows || []) {
      aggregator.markUnrecoverable(w.seriesKey, w.windowStart);
      out.incompleteWindows.push(`${w.seriesKey}|${w.windowStart}`);
      out.corruptWindows.push(w);
    }
    if (wal.corruptSegments > 0 && !(result.corruptWindows || []).length) {
      aggregator.markAllActiveUnrecoverable();
    }
  }

  if (persistCheckpoint && out.checkpointSequence > 0) {
    await wal.persistCheckpoint(out.checkpointSequence);
  }
  return out;
}

module.exports = { replayWalInto };
