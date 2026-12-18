const path = require('node:path');
const { Registry } = require('./registry');
const { TimeWheel } = require('./time-wheel');
const { Aggregator } = require('./aggregator');
const { RingBuffer } = require('./ring-buffer');
const { WalWriter } = require('./wal-writer');
const { QueryEngine } = require('./query');
const { Storage } = require('./storage');
const { SingleWriterLease } = require('./lease');
const { Coordinator } = require('./coordinator');
const { bootstrap } = require('./bootstrap');
const { loadRules } = require('./rules');
const { loadRulesFromPath } = require('./rules-loader');
const { fromPages } = require('./backfill');
const { renderPrometheus } = require('./exporter');
const { fail, codes, StatisticsError } = require('./errors');
const { LEVEL_MS } = require('./series-key');
const { ProviderGate } = require('./provider-gate');
const { TenantGuard } = require('./tenant');
const { attachWorkerExclusive } = require('./worker-bridge');
const { createSse } = require('./sse');
const { createStats } = require('./stats');
const { createRollupOps } = require('./rollup-ops');

function createEngine(options = {}) {
  const instanceId = options.instanceId || 'local';
  const leaseKey = options.leaseKey || 'default';
  const log = options.log || console;
  const workerExclusive = options.threadingModel === 'worker-exclusive';
  const tenantGuard = new TenantGuard(options);
  const stats = createStats();
  const providerGate = new ProviderGate({
    timeoutMs: options.providerTimeoutMs,
    concurrency: options.providerConcurrency,
    circuitMs: options.providerCircuitMs
  });
  const registry = new Registry({
    autoRegister: options.autoRegister === true,
    defaultCardinalityLimit: options.defaultCardinalityLimit,
    tenantGuard,
    stats
  });
  const timeWheel = new TimeWheel({
    activeLevel: options.activeLevel || '1m',
    lateBucketCount: options.lateBucketCount ?? 5
  });
  const ring = new RingBuffer({
    capacityBytes: options.ringCapacity ?? 1024 * 1024,
    maxItems: options.maxItems
  });

  const eventIdSets = new Map(); // windowStart -> Set(eventId)
  const eventIdMaxKeys = options.eventIdMaxKeys ?? 1000000;
  let eventIdKeys = 0;
  const flags = { disableLocalDelta: workerExclusive };

  const aggregator = new Aggregator({
    registry,
    timeWheel,
    onDelta: item => {
      // Self-observability + exporter cumulative totals (memory metrics included).
      stats.inc('events_accepted_total');
      const seriesForStats = registry.getSeriesByKey(item.seriesKey);
      if (seriesForStats) {
        stats.addSeriesDelta(seriesForStats.id, item.kind, item.payload);
      }
      if (flags.disableLocalDelta) return;
      const series = seriesForStats;
      // persistence:memory never enters WAL / ring
      if (series?.persistence === 'memory') return;
      if (options.disableWal && !options.forceRing) return;
      const ok = ring.push(item);
      if (!ok) {
        stats.inc('events_dropped_total');
        const ws = timeWheel.windowStart(item.ts);
        aggregator.markIncomplete(item.seriesKey, ws);
      }
      for (const w of ring.takeDroppedWindows()) {
        const parts = w.split('|');
        const ts = Number(parts.pop());
        const seriesKey = parts.join('|');
        aggregator.markIncomplete(seriesKey, timeWheel.windowStart(ts));
      }
    }
  });

  let storage = null;
  if (options.models && options.Op) {
    storage = new Storage({
      models: options.models,
      instanceId,
      backfillInstanceId: options.backfillInstanceId || 'backfill',
      Op: options.Op,
      log
    });
  }

  const walDir = options.walDir ? path.join(options.walDir, String(instanceId).replace(/[^\w.-]+/g, '_')) : null;

  // Worker-exclusive: WAL lives in the worker thread
  const wal =
    options.disableWal || workerExclusive
      ? null
      : new WalWriter({
          walDir,
          batchBytes: options.batchBytes,
          batchMs: options.batchMs,
          walFsyncInterval: options.walFsyncInterval,
          ring,
          stats,
          log
        });

  const memoryRetentionMs = options.memoryRetentionMs ?? 24 * 60 * 60 * 1000;
  const walRetentionMs = options.walRetentionMs ?? 24 * 60 * 60 * 1000;
  const walMaxBytes = options.walMaxBytes ?? 64 * 1024 * 1024;
  const walPruneIntervalMs = options.walPruneIntervalMs ?? 60 * 1000;
  let lastWalPruneAt = 0;

  const pruneMemory = () => {
    const step = LEVEL_MS[timeWheel.activeLevel] || 60000;
    // Durable mode: older windows live in storage/rollups, memory only keeps
    // the late-event horizon. WAL-only mode has no durable window store, so
    // keep a bounded in-memory retention instead of growing forever.
    const horizonMs = storage ? (timeWheel.lateBucketCount - 1) * step : memoryRetentionMs;
    const oldest = timeWheel.windowStart(Date.now()) - horizonMs;
    aggregator.evictBefore(oldest);
    for (const ws of [...eventIdSets.keys()]) {
      if (ws < oldest) {
        const set = eventIdSets.get(ws);
        eventIdKeys -= set ? set.size : 0;
        eventIdSets.delete(ws);
      }
    }
    if (eventIdKeys < 0) eventIdKeys = 0;
  };

  const maybePruneWal = async () => {
    if (!wal || storage) return;
    const now = Date.now();
    if (now - lastWalPruneAt < walPruneIntervalMs) return;
    lastWalPruneAt = now;
    await wal.pruneOldRecords({
      beforeTs: now - walRetentionMs,
      maxBytes: walMaxBytes
    });
  };

  const lease = new SingleWriterLease({
    storage,
    leaseKey,
    instanceId,
    log
  });

  const coordinator = new Coordinator({ virtualNodes: options.virtualNodes });
  coordinator.addNode(instanceId);

  const query = new QueryEngine({
    registry,
    aggregator,
    storage,
    timeWheel,
    providerGate,
    stats
  });

  const engine = {
    registry,
    aggregator,
    timeWheel,
    ring,
    wal,
    storage,
    lease,
    coordinator,
    query,
    sse: createSse({ cache: options.cache, log }),
    stats,
    instanceId,
    leaseKey,
    log,
    readiness: 'not-ready',
    degraded: false,
    checkpointSequence: 0,
    codes,
    StatisticsError,

    register(def) {
      return registry.register(def);
    },
    registerSeries(input) {
      return registry.registerSeries(input);
    },
    ensureSeries(name, labels) {
      return registry.ensureSeries(name, labels);
    },
    record(seriesId, value, ts) {
      if (engine.readiness === 'not-ready') fail(codes.E_NOT_READY, 'statistics not ready');
      return aggregator.record(seriesId, value, ts);
    },
    observe(seriesId, value, ts) {
      if (engine.readiness === 'not-ready') fail(codes.E_NOT_READY, 'statistics not ready');
      return aggregator.observe(seriesId, value, ts);
    },
    set(seriesId, value, ts) {
      if (engine.readiness === 'not-ready') fail(codes.E_NOT_READY, 'statistics not ready');
      return aggregator.set(seriesId, value, ts);
    },
    recordByKey(seriesKey, value, ts) {
      const series = registry.getSeriesByKey(seriesKey);
      if (!series) fail(codes.E_UNREGISTERED_SERIES, `unknown seriesKey ${seriesKey}`);
      // Delegate to the facade so worker-exclusive dual-write also applies.
      return engine.record(series.id, value, ts);
    },

    async replay(seriesId, events) {
      const series = registry.getSeriesById(seriesId);
      const accepted = [];
      for (const ev of events || []) {
        // Resolve defaults BEFORE bucketing the dedup key: ev.ts may be absent,
        // and windowStart(undefined) is NaN (a bucket that is never pruned).
        const ts = ev.ts ?? Date.now();
        const value = ev.value ?? 1;
        if (ev.eventId) {
          // §12.1: key is (seriesKey, eventId), bucketed by event window.
          const ws = timeWheel.windowStart(ts);
          let set = eventIdSets.get(ws);
          if (!set) {
            set = new Set();
            eventIdSets.set(ws, set);
          }
          const dedupKey = `${series.seriesKey}|${ev.eventId}`;
          if (set.has(dedupKey)) continue;
          if (eventIdKeys >= eventIdMaxKeys) {
            fail(codes.E_EVENT_ID_DEDUP_FULL, 'eventId dedup table full');
          }
          set.add(dedupKey);
          eventIdKeys += 1;
        }
        // Cold path: bypass late-event window (same as WAL applyDelta)
        aggregator.applyEvent(series.seriesKey, series.kind, { ts, value });
        accepted.push({ ts, value });
      }
      stats.inc('wal_replay_events_total', accepted.length);
      if (typeof engine._applyReplayToWorker === 'function' && accepted.length) {
        engine._applyReplayToWorker(seriesId, accepted);
      }
    },

    async importWindows(rows) {
      if (!storage) fail(codes.E_NOT_READY, 'storage not configured');
      await storage.upsertWindowsBulk(rows, { chunkSize: 500 });
    },

    backfill: {
      fromPages: opts => fromPages(engine, opts)
    },

    async flushToStorage({ skipWindows = false } = {}) {
      const flushStartedAt = Date.now();
      if (!storage) {
        // WAL-only mode: WAL is the only persistence layer. Flush pending ring
        // records, keep memory/dedup bounded and expire old WAL records.
        if (wal) await wal.flush();
        pruneMemory();
        await maybePruneWal();
        return;
      }
      // Freeze the WAL boundary AND capture the DB snapshot synchronously in the
      // same turn. Events arriving during the async writes below are excluded
      // from both: they stay in the WAL (seq > through) and are not in the
      // snapshot, so restart replay applies them on top of the stored base.
      let through = 0;
      if (wal) {
        if (typeof wal.enqueueFromRing === 'function') wal.enqueueFromRing();
        through = wal.seq || 0;
      }
      const windowBatch = [];
      for (const item of skipWindows ? [] : aggregator.listActiveWindows()) {
        const series = registry.getSeriesById(item.seriesId);
        if (series.persistence !== 'durable') continue;
        const snap = aggregator.snapshotWindow(item.seriesId, item.windowStart);
        if (!snap) continue;
        windowBatch.push({
          seriesKey: snap.seriesKey,
          level: timeWheel.activeLevel,
          windowStart: item.windowStart,
          atomicValues: {
            sum: snap.sum,
            count: snap.count,
            min: snap.min,
            max: snap.max,
            sketch: snap.sketch
          },
          completeness: snap.completeness,
          instanceId
        });
      }
      const gaugeBatch = [];
      for (const series of registry.listSeries()) {
        if (series.kind !== 'gauge') continue;
        if (series.persistence !== 'durable') continue;
        const g = aggregator.getGauge(series.id);
        if (!g) continue;
        gaugeBatch.push({
          seriesKey: series.seriesKey,
          value: g.last,
          ts: g.ts,
          instanceId
        });
      }
      // Snapshot and boundary are frozen; only now start async I/O.
      if (wal) await wal.flush();
      if (windowBatch.length) {
        await storage.upsertWindowsBulk(windowBatch, { chunkSize: 500 });
      }
      for (const gaugeRow of gaugeBatch) {
        await storage.upsertGauge(gaugeRow);
      }
      // Persist checkpoint + truncate only the WAL prefix covered by the snapshot.
      if (wal && through > 0) {
        engine.checkpointSequence = Math.max(engine.checkpointSequence || 0, through);
        await wal.persistCheckpoint(through);
        if (options.walTruncateOnFlush !== false) {
          await wal.truncateThrough(through);
        }
      }
      stats.set('flush_duration_seconds', (Date.now() - flushStartedAt) / 1000);
      stats.set('flush_batch_size', windowBatch.length);
      // Bound memory: drop slots / eventId sets older than the retention horizon
      pruneMemory();
    },

    /**
     * S4: when WAL replay was truncated, hydrate active windows from durable storage
     * so recent in-memory slots are not permanently under-counted.
     */
    async repairActiveWindowsFromStorage() {
      if (!storage) return { hydrated: 0 };
      const now = Date.now();
      const level = timeWheel.activeLevel;
      const step = LEVEL_MS[level] || 60000;
      const from = timeWheel.windowStart(now) - (timeWheel.lateBucketCount + 1) * step;
      const to = now + step;
      const seriesKeys = registry
        .listSeries()
        .filter(s => s.persistence === 'durable' && s.kind !== 'gauge')
        .map(s => s.seriesKey);
      let hydrated = 0;
      if (seriesKeys.length) {
        const rows = await storage.queryWindows({ seriesKeys, level, from, to });
        for (const row of storage.mergeRows(rows)) {
          aggregator.hydrateWindow(row.seriesKey, row.windowStart, {
            count: row.count,
            sum: row.sum,
            min: row.min,
            max: row.max,
            sketch: row.sketch ? row.sketch.toJSON() : null,
            completeness: row.completeness
          });
          hydrated += 1;
        }
      }
      for (const series of registry.listSeries()) {
        if (series.kind !== 'gauge' || series.persistence !== 'durable') continue;
        const row = await storage.getGauge(series.seriesKey);
        if (!row) continue;
        aggregator.hydrateGauge(series.seriesKey, row.value, +new Date(row.ts));
        hydrated += 1;
      }
      return { hydrated };
    },

    loadRules(list) {
      loadRules(list, registry);
    },

    describe() {
      return {
        readiness: engine.readiness,
        degraded: engine.degraded,
        threadingModel: workerExclusive ? 'worker-exclusive' : 'main',
        s5Armed: !!engine.s5Armed,
        multiTenant: tenantGuard.enabled,
        metrics: registry.listMetrics().map(m => ({
          name: m.name,
          kind: m.kind,
          labelNames: m.labelNames,
          unit: m.unit,
          semantics: m.semantics,
          derives: m.derives,
          forbidden: m.forbidden,
          staleness: m.staleness,
          persistence: m.persistence,
          namespace: m.namespace
        })),
        rules: [...registry.rules.keys()],
        seriesCount: registry.listSeries().length,
        startup: {
          stages: engine.startupStages,
          durationMs: engine.startupDurationMs,
          completeAt: engine.startupCompleteAt || null,
          incompleteWindows: engine.startupIncompleteWindows || []
        },
        watermarks: engine._lastWatermarkLag || null,
        stats: stats.snapshot(registry)
      };
    },

    getHealth() {
      stats.set('ring_buffer_utilization', ring.utilization());
      const health = {
        readiness: engine.readiness,
        degraded: engine.degraded,
        s5Armed: !!engine.s5Armed,
        startup: engine.describe().startup,
        stats: stats.snapshot(registry)
      };
      if (wal) {
        health.stats.wal_pending_bytes = Buffer.byteLength(wal.pending.join('\n'), 'utf8');
      }
      return health;
    },

    renderMetrics() {
      stats.set('ring_buffer_utilization', ring.utilization());
      return renderPrometheus(registry, aggregator, instanceId, stats, timeWheel);
    },

    async start() {
      if (wal) await wal.open();
      // allow writes during bootstrap for tests that register first — readiness gates after
      engine.readiness = 'starting';
      const result = await bootstrap(engine, {
        replayBlockingRecords: options.replayBlockingRecords,
        replayBlockingBytes: options.replayBlockingBytes,
        runS4: options.runS4
      });
      engine._flushTimer = setInterval(() => {
        engine.flushToStorage().catch(err => log.error?.({ err }, 'flush failed'));
      }, options.flushIntervalMs ?? 5000);
      if (engine._flushTimer.unref) engine._flushTimer.unref();

      engine._rollupTimer = setInterval(async () => {
        const ok = await lease.tryAcquire();
        if (!ok) {
          engine.leaseExpiredTotal = (engine.leaseExpiredTotal || 0) + 1;
          stats.inc('task_lease_expired_total');
          return;
        }
        try {
          await engine.advanceRollupFromWatermarks({ to: Date.now() });
        } catch (err) {
          log.error?.({ err }, 'rollup from watermark failed');
        }
      }, options.rollupIntervalMs ?? 60000);
      if (engine._rollupTimer.unref) engine._rollupTimer.unref();

      return result;
    },

    async close() {
      if (engine._flushTimer) clearInterval(engine._flushTimer);
      if (engine._rollupTimer) clearInterval(engine._rollupTimer);
      await engine.flushToStorage();
      if (wal) await wal.close();
      await lease.release();
    }
  };

  // Watermark / rollup maintenance as an injected mixin.
  Object.assign(engine, createRollupOps({ storage, lease, leaseKey, stats, engine }));

  // For unit tests: allow record before start by setting ready manually
  if (options.readyImmediately) {
    engine.readiness = 'ready';
    engine.s5Armed = true;
  }

  if (options.rulesPath) {
    engine.loadRules(loadRulesFromPath(options.rulesPath));
  }
  if (options.rules?.length) {
    engine.loadRules(options.rules);
  }

  if (workerExclusive) {
    attachWorkerExclusive(engine, { ...options, walDir: options.walDir });
    flags.disableLocalDelta = true;
  }

  return engine;
}

module.exports = { createEngine };
