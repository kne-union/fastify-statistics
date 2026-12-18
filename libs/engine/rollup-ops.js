const { fail, codes } = require('./errors');
const { ROLLUP_CHAIN } = require('./storage');
const { truncateWindowStart } = require('./series-key');

const WATERMARK_LEVELS = ['1m', '5m', '1h', '1d', '1w', '1mo'];

/**
 * Watermark / rollup maintenance for the engine facade. Kept in its own module
 * so the main engine factory stays focused on wiring + hot path. All dependencies
 * are injected; cross-calls go through `engine` so worker-exclusive wrapping and
 * test stubs still apply.
 */
function createRollupOps({ storage, lease, leaseKey, stats, engine }) {
  // A rollup can outlive the 15s lease TTL; renew while a writer task runs.
  async function withLeaseRenew(task) {
    if (!lease.held) return task();
    const intervalMs = Math.max(1000, Math.floor((lease.ttlMs || 15000) / 3));
    const timer = setInterval(() => {
      lease.renew().then(ok => {
        if (!ok) stats.inc('task_lease_expired_total');
      });
    }, intervalMs);
    if (timer.unref) timer.unref();
    try {
      return await task();
    } finally {
      clearInterval(timer);
    }
  }

  async function acquireLease() {
    if (lease.held) return;
    const ok = await lease.tryAcquire();
    if (!ok) fail(codes.E_ROLLUP_LEASE_REQUIRED, 'need rollup lease');
  }

  return {
    async rebuildRollup(opts = {}) {
      if (!storage) fail(codes.E_NOT_READY, 'storage not configured');
      await acquireLease();
      return withLeaseRenew(() =>
        storage.rebuildRollup({
          ...opts,
          leaseKey,
          advanceWatermark: opts.advanceWatermark !== false
        })
      );
    },

    async getWatermark(level) {
      if (!storage) return null;
      return storage.getWatermark(leaseKey, level);
    },

    async setWatermark(level, nextWindowStart, opts = {}) {
      if (!storage) fail(codes.E_NOT_READY, 'storage not configured');
      return storage.setWatermark(leaseKey, level, nextWindowStart, opts);
    },

    async listWatermarks() {
      if (!storage) return [];
      return storage.listWatermarks(leaseKey);
    },

    /** Per-level lag vs wall clock (ms). Positive = watermark behind now. */
    async getWatermarkLag(at = Date.now()) {
      const out = [];
      for (const level of WATERMARK_LEVELS) {
        const next = storage ? await storage.getWatermark(leaseKey, level) : null;
        out.push({
          level,
          nextWindowStart: next,
          lagMs: next == null ? null : Math.max(0, at - next)
        });
      }
      return out;
    },

    /**
     * Catch up rollup from each level's watermark to closed windows before `to`.
     * Requires rollup lease. Advances watermarks on success.
     */
    async advanceRollupFromWatermarks({ to = Date.now(), levels, lookbackMs } = {}) {
      if (!storage) fail(codes.E_NOT_READY, 'storage not configured');
      await acquireLease();
      return withLeaseRenew(async () => {
        const chain = levels ? ROLLUP_CHAIN.filter(x => levels.includes(x.level)) : ROLLUP_CHAIN;
        const defaultLookback = lookbackMs ?? 24 * 60 * 60 * 1000;
        const steps = [];
        for (const step of chain) {
          const closedTo = truncateWindowStart(to, step.level);
          let from = await storage.getWatermark(leaseKey, step.level);
          if (from == null) {
            from = truncateWindowStart(to - defaultLookback, step.level);
            await storage.setWatermark(leaseKey, step.level, from, { force: true });
          }
          if (from >= closedTo) {
            steps.push({ level: step.level, from, to: closedTo, skipped: true });
            continue;
          }
          await storage.rebuildRollup({
            from,
            to: closedTo,
            levels: [step.level],
            leaseKey,
            advanceWatermark: true
          });
          const next = await storage.getWatermark(leaseKey, step.level);
          steps.push({
            level: step.level,
            from,
            to: closedTo,
            skipped: false,
            nextWindowStart: next
          });
        }
        engine._lastWatermarkLag = await engine.getWatermarkLag(to);
        const maxLag = Math.max(0, ...engine._lastWatermarkLag.map(x => x.lagMs || 0).filter(Number.isFinite));
        stats.set('startup_watermark_lag_seconds', maxLag / 1000);
        return { steps, at: to, lag: engine._lastWatermarkLag };
      });
    },

    async runStartupCompensate() {
      if (!storage) return;
      const ok = await lease.tryAcquire();
      if (!ok) return;
      engine.compensating = true;
      try {
        await engine.advanceRollupFromWatermarks({ to: Date.now() });
      } finally {
        engine.compensating = false;
      }
    }
  };
}

module.exports = { createRollupOps };
