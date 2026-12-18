/**
 * Model A worker: owns Aggregator + TimeWheel + Ring + WAL.
 * Series ids are assigned on the main thread and synced here.
 */
const { parentPort, workerData } = require('node:worker_threads');
const { Registry } = require('./registry');
const { TimeWheel } = require('./time-wheel');
const { Aggregator } = require('./aggregator');
const { RingBuffer } = require('./ring-buffer');
const { WalWriter } = require('./wal-writer');
const { replayWalInto } = require('./wal-replay');
const { LEVEL_MS } = require('./series-key');
const path = require('node:path');

const registry = new Registry({
  autoRegister: workerData.autoRegister === true,
  defaultCardinalityLimit: workerData.defaultCardinalityLimit
});
const timeWheel = new TimeWheel({
  activeLevel: workerData.activeLevel || '1m',
  lateBucketCount: workerData.lateBucketCount ?? 5
});
const ring = new RingBuffer({
  capacityBytes: workerData.ringCapacity ?? 1024 * 1024,
  maxItems: workerData.maxItems
});

const aggregator = new Aggregator({
  registry,
  timeWheel,
  onDelta: item => {
    const series = registry.getSeriesByKey(item.seriesKey);
    if (series?.persistence === 'memory') return;
    if (workerData.disableWal) return;
    const ok = ring.push(item);
    if (!ok) {
      aggregator.markIncomplete(item.seriesKey, timeWheel.windowStart(item.ts));
    }
    // Mirror the main-thread path: windows evicted by a full ring must be
    // marked incomplete instead of silently losing data, and the dropped set
    // must be drained so it does not grow forever.
    for (const w of ring.takeDroppedWindows()) {
      const parts = w.split('|');
      const ts = Number(parts.pop());
      const seriesKey = parts.join('|');
      aggregator.markIncomplete(seriesKey, timeWheel.windowStart(ts));
    }
  }
});

const memoryRetentionMs = workerData.memoryRetentionMs ?? 24 * 60 * 60 * 1000;
const walRetentionMs = workerData.walRetentionMs ?? 24 * 60 * 60 * 1000;
const walMaxBytes = workerData.walMaxBytes;
const walPruneIntervalMs = workerData.walPruneIntervalMs ?? 60 * 1000;
let lastWalPruneAt = 0;

function pruneWorkerMemory() {
  const step = LEVEL_MS[timeWheel.activeLevel] || 60000;
  const horizonMs = workerData.hasStorage === true ? ((timeWheel.lateBucketCount ?? 5) - 1) * step : memoryRetentionMs;
  const oldest = timeWheel.windowStart(Date.now()) - horizonMs;
  aggregator.evictBefore(oldest);
}

async function maybePruneWorkerWal() {
  if (!wal || workerData.hasStorage === true) return;
  const now = Date.now();
  if (now - lastWalPruneAt < walPruneIntervalMs) return;
  lastWalPruneAt = now;
  await wal.pruneOldRecords({ beforeTs: now - walRetentionMs, maxBytes: walMaxBytes });
}

let wal = null;
if (!workerData.disableWal && workerData.walDir) {
  const walDir = path.join(workerData.walDir, String(workerData.instanceId || 'local').replace(/[^\w.-]+/g, '_'));
  wal = new WalWriter({
    walDir,
    batchMs: workerData.batchMs,
    walFsyncInterval: workerData.walFsyncInterval,
    ring
  });
}

/**
 * Snapshot worker-side slots so the main-thread mirror (used by QueryEngine) can
 * hydrate after a restart replay. Includes window slots (counter/histogram) and
 * gauges, keyed by seriesKey so hydrate does not depend on id stability.
 */
function collectRestoreSnapshot() {
  const windows = aggregator.listActiveWindows().map(item => ({
    seriesKey: (registry.getSeriesById(item.seriesId) || {}).seriesKey,
    windowStart: item.windowStart,
    snap: aggregator.snapshotWindow(item.seriesId, item.windowStart)
  }));
  const gauges = [];
  for (const series of registry.listSeries()) {
    if (series.kind !== 'gauge') continue;
    const g = aggregator.getGauge(series.id);
    if (g) gauges.push({ seriesKey: series.seriesKey, value: g.last, ts: g.ts });
  }
  return { windows, gauges };
}

function snapshotActiveWindows() {
  return aggregator.listActiveWindows().map(item => ({
    seriesId: item.seriesId,
    windowStart: item.windowStart,
    snap: aggregator.snapshotWindow(item.seriesId, item.windowStart)
  }));
}

function reply(id, ok, result, error) {
  if (id == null) return;
  parentPort.postMessage({
    type: 'rpc-result',
    id,
    ok,
    result,
    error: error ? String(error.message || error) : null
  });
}

function syncMetric(def) {
  registry.register(def);
}

function syncSeries(series) {
  // getSeriesById() throws when absent; use the raw Map for an existence check.
  if (registry.seriesById.get(series.id)) return;
  const metric = registry.getMetric(series.name);
  const installed = {
    id: series.id,
    name: series.name,
    kind: series.kind || metric.kind,
    labels: series.labels,
    seriesKey: series.seriesKey,
    overflow: !!series.overflow,
    persistence: series.persistence || metric.persistence,
    critical: !!series.critical,
    metric
  };
  registry.seriesByKey.set(installed.seriesKey, installed);
  registry.seriesById.set(installed.id, installed);
  if (installed.id >= registry.nextId) registry.nextId = installed.id + 1;
}

parentPort.on('message', async msg => {
  if (!msg || !msg.type) return;
  try {
    switch (msg.type) {
      case 'start': {
        let replay = null;
        const baselines = msg.payload && msg.payload.baselines;
        if (baselines) {
          // Seed storage base state BEFORE replaying WAL deltas (same reason as
          // the main-thread bootstrap: post-checkpoint records are deltas).
          for (const w of baselines.windows || []) {
            aggregator.hydrateWindow(w.seriesKey, w.windowStart, w.snap);
          }
          for (const g of baselines.gauges || []) {
            aggregator.hydrateGauge(g.seriesKey, g.value, g.ts);
          }
        }
        if (wal) {
          await wal.open();
          // Worker owns the authoritative Aggregator/WAL. On restart the main
          // thread nulls its own WAL during bootstrap, so without replay here
          // the worker's in-memory slots come back empty and recent (unflushed)
          // data is lost. Replay through the shared S1 code path.
          replay = await replayWalInto({
            wal,
            aggregator,
            timeWheel,
            checkpointSequence: Number(msg.payload && msg.payload.checkpointSequence) || 0,
            maxRecords: msg.payload && msg.payload.replayBlockingRecords,
            maxBytes: msg.payload && msg.payload.replayBlockingBytes,
            // WAL-only mode (no durable storage): never persist the checkpoint,
            // otherwise a second restart skips every WAL record and loses data.
            persistCheckpoint: workerData.hasStorage === true
          });
        }
        const replayMeta = replay
          ? {
              applied: replay.applied,
              checkpointSequence: replay.checkpointSequence,
              degraded: replay.degraded,
              truncated: replay.truncated
            }
          : null;
        parentPort.postMessage({ type: 'started', replay: replayMeta });
        // Mirror payload: worker owns authoritative slots; after replay we hand
        // the main thread one snapshot so QueryEngine can read recovered data.
        const restore = replay && replay.applied > 0 ? collectRestoreSnapshot() : null;
        reply(msg.id, true, { ok: true, replay, restore });
        break;
      }
      case 'syncMetric':
        syncMetric(msg.payload);
        reply(msg.id, true, { ok: true });
        break;
      case 'syncSeries':
        syncSeries(msg.payload);
        reply(msg.id, true, { ok: true });
        break;
      case 'record':
        aggregator.record(msg.payload.seriesId, msg.payload.value, msg.payload.ts);
        break;
      case 'observe':
        aggregator.observe(msg.payload.seriesId, msg.payload.value, msg.payload.ts);
        break;
      case 'set':
        aggregator.set(msg.payload.seriesId, msg.payload.value, msg.payload.ts);
        break;
      case 'replay': {
        const series = registry.getSeriesById(msg.payload.seriesId);
        for (const ev of msg.payload.events || []) {
          aggregator.applyEvent(series.seriesKey, series.kind, ev);
        }
        reply(msg.id, true, { ok: true });
        break;
      }
      case 'prepareFlush': {
        // Freeze boundary + snapshot synchronously in one turn so events
        // arriving during the async flush below are in neither.
        if (wal && typeof wal.enqueueFromRing === 'function') wal.enqueueFromRing();
        const through = wal ? wal.seq : 0;
        const windows = snapshotActiveWindows();
        if (workerData.hasStorage !== true) pruneWorkerMemory();
        if (wal) await wal.flush();
        if (workerData.hasStorage !== true) await maybePruneWorkerWal();
        reply(msg.id, true, { through, windows });
        break;
      }
      case 'commitFlush': {
        const through = Number(msg.payload?.through) || 0;
        // Defense in depth: without a durable store the WAL is the sole source
        // of truth. Acknowledge but never advance checkpoint / truncate it.
        if (wal && through > 0 && workerData.hasStorage === true) {
          await wal.persistCheckpoint(through);
          if (msg.payload?.truncate !== false) await wal.truncateThrough(through);
          // Only evict after the durable write succeeded (matches main path).
          pruneWorkerMemory();
        }
        reply(msg.id, true, { through, committed: true });
        break;
      }
      case 'listActiveWindows': {
        reply(msg.id, true, snapshotActiveWindows());
        break;
      }
      case 'getGauge':
        reply(msg.id, true, aggregator.getGauge(msg.payload.seriesId));
        break;
      case 'close':
        if (wal) await wal.close();
        reply(msg.id, true, { closed: true });
        break;
      default:
        reply(msg.id, false, null, new Error(`unknown ${msg.type}`));
    }
  } catch (err) {
    reply(msg.id, false, null, err);
  }
});

parentPort.postMessage({ type: 'ready' });
