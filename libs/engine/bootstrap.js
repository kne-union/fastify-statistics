const { replayWalInto } = require('./wal-replay');
const { LEVELS } = require('./series-key');

/**
 * S0–S5 startup. Ready only waits S0–S3; S4/S5 run without blocking listen.
 * S4 = repair active windows from storage (if WAL truncated) + compensate rollup.
 * S5 = exporter/service-mode armed.
 */
async function bootstrap(engine, options = {}) {
  const stages = {};
  const started = Date.now();
  engine.readiness = 'not-ready';
  engine.degraded = false;
  engine.startupIncompleteWindows = [];
  engine.s5Armed = false;
  engine._walTruncatedOnBoot = false;

  // S0
  const t0 = Date.now();
  engine.registry.validateDerives();
  stages.S0 = Date.now() - t0;

  // S1 bounded WAL replay — prefer newest when capped (active windows first).
  // Delegated to the shared replayWalInto so the main thread and the worker
  // thread recover through exactly the same code path.
  const t1 = Date.now();
  // Seed recent durable windows from storage BEFORE replaying WAL deltas.
  // WAL records after the checkpoint are deltas relative to the last flushed
  // snapshot; replaying them into empty slots would shadow the stored base and
  // under-count the window after a restart.
  if (engine.storage && typeof engine.repairActiveWindowsFromStorage === 'function') {
    try {
      await engine.repairActiveWindowsFromStorage();
    } catch (err) {
      engine.log?.error?.({ err }, 'baseline hydrate before replay failed');
    }
  }
  const replay = await replayWalInto({
    wal: engine.wal,
    aggregator: engine.aggregator,
    timeWheel: engine.timeWheel,
    checkpointSequence: engine.checkpointSequence,
    maxRecords: options.replayBlockingRecords,
    maxBytes: options.replayBlockingBytes,
    // WAL-only mode (no durable store): replay applies every record on each
    // boot; persisting a checkpoint here would skip them all on the next boot.
    persistCheckpoint: !!engine.storage,
    log: engine.log
  });
  engine.checkpointSequence = replay.checkpointSequence;
  engine.stats?.inc('wal_replay_events_total', replay.applied);
  engine.stats?.inc('wal_corrupt_segments_total', replay.corruptSegments || 0);
  engine.stats?.set('startup_watermark_lag_seconds', 0);
  engine._walTruncatedOnBoot = replay.truncated;
  if (replay.degraded) engine.degraded = true;
  engine.startupIncompleteWindows.push(...replay.incompleteWindows);
  stages.S1 = Date.now() - t1;

  // S2 memory rebuilt via replay (plus S4 may hydrate from storage)
  stages.S2 = 0;

  // S3 watermarks
  const t3 = Date.now();
  if (engine.storage) {
    for (const level of LEVELS) {
      const wm = await engine.storage.getWatermark(engine.leaseKey, level);
      if (wm == null) {
        await engine.storage.setWatermark(engine.leaseKey, level, Date.now());
      }
    }
  }
  stages.S3 = Date.now() - t3;

  engine.readiness = engine.degraded ? 'degraded-ready' : 'ready';
  engine.startupStages = stages;
  engine.startupDurationMs = Date.now() - started;
  engine.stats?.set('startup_duration_seconds', engine.startupDurationMs / 1000);

  // S4 background: always repair recent durable windows from storage (covers WAL
  // truncate-after-flush + bounded-replay pile-up), then rollup compensate
  if (options.runS4 !== false) {
    setImmediate(() => {
      const t4 = Date.now();
      Promise.resolve()
        .then(async () => {
          await engine.repairActiveWindowsFromStorage?.();
          await engine.runStartupCompensate?.();
        })
        .then(() => {
          engine.startupStages = { ...engine.startupStages, S4: Date.now() - t4 };
        })
        .catch(err => engine.log?.error?.({ err }, 'S4 compensate failed'))
        .finally(() => {
          const t5 = Date.now();
          engine.s5Armed = true;
          engine.startupCompleteAt = Date.now();
          engine.startupStages = { ...engine.startupStages, S5: Date.now() - t5 };
        });
    });
  } else {
    engine.s5Armed = true;
    engine.startupCompleteAt = Date.now();
    stages.S4 = 0;
    stages.S5 = 0;
    engine.startupStages = stages;
  }

  return { readiness: engine.readiness, stages, degraded: engine.degraded };
}

module.exports = { bootstrap };
