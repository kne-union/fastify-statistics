const path = require('node:path');
const { Worker } = require('node:worker_threads');
const { fail, codes } = require('./errors');
const { LEVEL_MS } = require('./series-key');

/**
 * Model A: Aggregator/WAL in Worker; main keeps Registry/Storage/Query/Lease.
 * seriesId assigned on main, synced to worker.
 */
function attachWorkerExclusive(engine, options) {
  const worker = new Worker(path.join(__dirname, 'worker-thread.js'), {
    workerData: {
      instanceId: options.instanceId,
      walDir: options.walDir,
      disableWal: options.disableWal === true,
      ringCapacity: options.ringCapacity,
      maxItems: options.maxItems,
      batchMs: options.batchMs,
      walFsyncInterval: options.walFsyncInterval,
      activeLevel: options.activeLevel,
      lateBucketCount: options.lateBucketCount,
      defaultCardinalityLimit: options.defaultCardinalityLimit,
      autoRegister: options.autoRegister,
      memoryRetentionMs: options.memoryRetentionMs,
      walRetentionMs: options.walRetentionMs,
      walMaxBytes: options.walMaxBytes,
      walPruneIntervalMs: options.walPruneIntervalMs,
      // WAL checkpoint/truncate is only safe when a durable store mirrors the
      // data. attachWorkerExclusive is called after storage is created.
      hasStorage: !!engine.storage
    }
  });

  let rpcId = 1;
  const pending = new Map();
  let workerReady = false;
  let workerDead = false;
  let closing = false;
  let readyError = null;
  const readyWaiters = [];

  worker.on('message', msg => {
    if (msg.type === 'ready') {
      workerReady = true;
      while (readyWaiters.length) readyWaiters.shift().resolve();
      return;
    }
    if (msg.type === 'rpc-result') {
      const p = pending.get(msg.id);
      if (!p) return;
      pending.delete(msg.id);
      if (p.timer) clearTimeout(p.timer);
      if (msg.ok) p.resolve(msg.result);
      else p.reject(new Error(msg.error || 'worker rpc failed'));
    }
  });

  worker.on('error', err => {
    engine.log?.error?.({ err }, 'statistics worker error');
    if (!workerReady) {
      readyError = err;
      while (readyWaiters.length) readyWaiters.shift().reject(err);
    }
  });

  worker.on('exit', code => {
    workerDead = true;
    if (closing) return;
    engine.degraded = true;
    engine.log?.error?.({ code }, 'statistics worker exited unexpectedly');
    if (!workerReady) {
      readyError = new Error(`statistics worker exited before ready (code=${code})`);
      while (readyWaiters.length) readyWaiters.shift().reject(readyError);
    }
    for (const [, p] of pending) {
      if (p.timer) clearTimeout(p.timer);
      p.reject(readyError || new Error('statistics worker exited'));
    }
    pending.clear();
  });

  function whenReady() {
    if (workerReady) return Promise.resolve();
    if (readyError) return Promise.reject(readyError);
    return new Promise((resolve, reject) => readyWaiters.push({ resolve, reject }));
  }

  function rpc(type, payload) {
    if (workerDead) {
      return Promise.reject(readyError || new Error('statistics worker exited'));
    }
    const id = rpcId++;
    let timer = null;
    const promise = new Promise((resolve, reject) => {
      timer = setTimeout(() => {
        if (pending.has(id)) {
          pending.delete(id);
          reject(new Error(`worker rpc timeout: ${type}`));
        }
      }, 10_000);
      pending.set(id, { resolve, reject, timer });
    });
    worker.postMessage({ type, id, payload });
    return promise;
  }

  engine._worker = worker;
  engine.threadingModel = 'worker-exclusive';

  // Main aggregator must not write WAL (worker owns it)
  engine._disableLocalDelta = true;

  function pushSync(type, payload) {
    whenReady()
      .then(() => {
        worker.postMessage({ type, payload });
      })
      .catch(() => {});
  }

  const serializableMetric = metric => {
    // Functions (provider) cannot be structured-cloned into the worker.
    const { provider, ...rest } = metric;
    return rest;
  };

  // A series carries a `metric` back-reference with functions; send only the
  // cloneable identity fields the worker needs to install it in its registry.
  const serializableSeries = series => ({
    id: series.id,
    name: series.name,
    kind: series.kind,
    labels: series.labels,
    seriesKey: series.seriesKey,
    overflow: series.overflow,
    persistence: series.persistence,
    critical: series.critical
  });

  const origRegister = engine.register.bind(engine);
  engine.register = def => {
    const metric = origRegister(def);
    pushSync('syncMetric', serializableMetric(metric));
    return metric;
  };

  const origRegisterSeries = engine.registerSeries.bind(engine);
  engine.registerSeries = input => {
    const series = origRegisterSeries(input);
    pushSync('syncSeries', serializableSeries(series));
    return series;
  };

  const origEnsure = engine.ensureSeries.bind(engine);
  engine.ensureSeries = (name, labels) => {
    const series = origEnsure(name, labels);
    pushSync('syncSeries', serializableSeries(series));
    return series;
  };

  // Dual-write: update main aggregator for live QueryEngine reads (WAL stays in worker;
  // main onDelta is disabled so ring/WAL are not duplicated). Hot-path postMessage to
  // worker remains a Model-A durability bridge — query must not depend on RPC.
  const mainAgg = engine.aggregator;
  engine.record = (seriesId, value, ts) => {
    if (engine.readiness === 'not-ready') fail(codes.E_NOT_READY, 'statistics not ready');
    const t = ts || Date.now();
    mainAgg.record(seriesId, value, t);
    worker.postMessage({ type: 'record', payload: { seriesId, value, ts: t } });
  };
  engine.observe = (seriesId, value, ts) => {
    if (engine.readiness === 'not-ready') fail(codes.E_NOT_READY, 'statistics not ready');
    const t = ts || Date.now();
    mainAgg.observe(seriesId, value, t);
    worker.postMessage({ type: 'observe', payload: { seriesId, value, ts: t } });
  };
  engine.set = (seriesId, value, ts) => {
    if (engine.readiness === 'not-ready') fail(codes.E_NOT_READY, 'statistics not ready');
    const t = ts || Date.now();
    mainAgg.set(seriesId, value, t);
    worker.postMessage({ type: 'set', payload: { seriesId, value, ts: t } });
  };

  // Cold-path replay must also reach the worker's authoritative WAL, otherwise
  // backfilled/repaired data disappears on the next restart.
  engine._applyReplayToWorker = (seriesId, events) => {
    worker.postMessage({ type: 'replay', payload: { seriesId, events } });
  };

  function syncExistingState() {
    for (const metric of engine.registry.listMetrics()) {
      worker.postMessage({ type: 'syncMetric', payload: serializableMetric(metric) });
    }
    for (const series of engine.registry.listSeries()) {
      worker.postMessage({ type: 'syncSeries', payload: serializableSeries(series) });
    }
  }

  // Seed worker replays with the last flushed storage state: WAL records after
  // the checkpoint are deltas relative to that snapshot, not absolute windows.
  async function collectStorageBaselines() {
    if (!engine.storage) return null;
    const tw = engine.timeWheel;
    const level = tw.activeLevel;
    const step = LEVEL_MS[level] || 60000;
    const now = Date.now();
    const from = tw.windowStart(now) - ((tw.lateBucketCount ?? 5) + 1) * step;
    const to = now + step;
    const seriesKeys = engine.registry
      .listSeries()
      .filter(s => s.persistence === 'durable' && s.kind !== 'gauge')
      .map(s => s.seriesKey);
    const windows = [];
    if (seriesKeys.length) {
      const rows = await engine.storage.queryWindows({ seriesKeys, level, from, to });
      for (const row of engine.storage.mergeRows(rows)) {
        windows.push({
          seriesKey: row.seriesKey,
          windowStart: row.windowStart,
          snap: {
            count: row.count,
            sum: row.sum,
            min: row.min,
            max: row.max,
            sketch: row.sketch ? row.sketch.toJSON() : null,
            completeness: row.completeness
          }
        });
      }
    }
    const gauges = [];
    for (const series of engine.registry.listSeries()) {
      if (series.kind !== 'gauge' || series.persistence !== 'durable') continue;
      const row = await engine.storage.getGauge(series.seriesKey);
      if (row) gauges.push({ seriesKey: series.seriesKey, value: row.value, ts: +new Date(row.ts) });
    }
    return { windows, gauges };
  }

  const origStart = engine.start.bind(engine);
  engine.start = async function startWithWorker() {
    await whenReady();
    // Registrations made before attachWorkerExclusive (or by options.rules)
    // would otherwise be invisible to worker replay. postMessage is ordered.
    syncExistingState();
    let baselines = null;
    if (engine.storage) {
      try {
        baselines = await collectStorageBaselines();
      } catch (err) {
        engine.log?.error?.({ err }, 'worker baseline hydration failed');
      }
    }
    // Worker owns the authoritative WAL. Pass the durable checkpoint + replay
    // limits so the worker can restore its own slots (S1) on restart.
    const started = await rpc('start', {
      checkpointSequence: engine.checkpointSequence || 0,
      replayBlockingRecords: options.replayBlockingRecords,
      replayBlockingBytes: options.replayBlockingBytes,
      baselines
    });

    // Mirror worker's replayed slots into the main aggregator: QueryEngine reads
    // the main mirror, so without this the recovered (unflushed) data is invisible.
    if (started && started.restore) {
      const mainAgg = engine.aggregator;
      for (const w of started.restore.windows || []) {
        if (!w.seriesKey) continue;
        mainAgg.hydrateWindow(w.seriesKey, w.windowStart, w.snap);
      }
      for (const g of started.restore.gauges || []) {
        mainAgg.hydrateGauge(g.seriesKey, g.value, g.ts);
      }
    }
    const workerReplay = started && started.replay ? started.replay : null;
    if (workerReplay) {
      engine.checkpointSequence = Math.max(engine.checkpointSequence || 0, workerReplay.checkpointSequence || 0);
      engine._workerReplay = workerReplay;
    }

    // Avoid opening WAL twice on main
    const hadWal = engine.wal;
    engine.wal = null;
    let result;
    try {
      result = await origStart();
    } finally {
      engine.wal = hadWal;
    }
    // bootstrap() resets degraded to false; re-apply worker replay degradation.
    if (workerReplay && workerReplay.degraded) {
      engine.degraded = true;
      result.degraded = true;
    }
    return result;
  };

  const origFlush = engine.flushToStorage.bind(engine);
  engine.flushToStorage = async function flushFromWorker() {
    let prepared = null;
    try {
      // Worker flushes its WAL and returns an atomic (snapshot, seq boundary)
      // pair, so checkpoint never advances past data that reached the DB.
      prepared = await rpc('prepareFlush', {});
    } catch (err) {
      engine.log?.error?.({ err }, 'worker prepareFlush failed');
      return origFlush({ skipWindows: true });
    }
    // Main mirror must not overwrite authoritative worker snapshots.
    // origFlush persists durable gauges (and runs memory cleanup); it is a
    // no-op for in-memory series and when no storage is configured.
    const result = await origFlush({ skipWindows: true });
    // No durable storage → the WAL is the ONLY persistence layer. Advancing the
    // checkpoint or truncating here would drop records that exist nowhere else,
    // so gauges/windows become permanently unrecoverable after a restart.
    // prepareFlush above still wrote pending deltas into the WAL file, which is
    // replayed in full on the next boot.
    if (!engine.storage || !(prepared?.through > 0)) return result;
    for (const item of prepared?.windows || []) {
      if (!item?.snap?.seriesKey) continue;
      // Mirror the main-thread flush filter: persistence:'memory' series must
      // never leak into durable storage.
      const series = engine.registry.getSeriesByKey(item.snap.seriesKey);
      if (!series || series.persistence !== 'durable') continue;
      await engine.storage.upsertWindow({
        seriesKey: item.snap.seriesKey,
        level: engine.timeWheel.activeLevel,
        windowStart: item.windowStart,
        atomicValues: {
          sum: item.snap.sum,
          count: item.snap.count,
          min: item.snap.min,
          max: item.snap.max,
          sketch: item.snap.sketch
        },
        completeness: item.snap.completeness,
        instanceId: engine.instanceId
      });
    }
    // Checkpoint + truncate only AFTER every durable value (windows above and
    // gauges in origFlush) reached the DB. Previously commitFlush ran first,
    // leaving a crash window where gauge deltas were truncated from the WAL
    // before their upsert had a chance to land.
    try {
      await rpc('commitFlush', {
        through: prepared.through,
        truncate: options.walTruncateOnFlush !== false
      });
    } catch (err) {
      engine.log?.error?.({ err }, 'worker commitFlush failed');
    }
    return result;
  };

  const origClose = engine.close.bind(engine);
  engine.close = async function closeWorker() {
    // Flush while worker still alive, then stop worker before main close
    try {
      await engine.flushToStorage();
    } catch {
      /* ignore */
    }
    try {
      await rpc('close', {});
    } catch {
      /* ignore */
    }
    closing = true;
    await worker.terminate();
    engine._worker = null;
    const prevFlush = engine.flushToStorage;
    engine.flushToStorage = async () => {};
    try {
      return await origClose();
    } finally {
      engine.flushToStorage = prevFlush;
    }
  };

  return engine;
}

module.exports = { attachWorkerExclusive };
