const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');
const { replayWalInto } = require('../libs/engine/wal-replay');
const { TimeWheel } = require('../libs/engine/time-wheel');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const tmpDir = prefix => fs.mkdtempSync(path.join(os.tmpdir(), prefix));

/**
 * Regression: WAL-only mode (worker-exclusive, no durable storage). The WAL is
 * the sole persistence layer, so checkpoint/truncate must never advance —
 * otherwise a set() gauge is truncated out of the WAL on flush (or skipped by
 * readAfter on the next boot) and is permanently lost.
 */
describe('WAL-only checkpoint safety (gauge data-loss regression)', function () {
  this.timeout(15000);

  const makeOpts = (walDir, instanceId) => ({
    threadingModel: 'worker-exclusive',
    walDir,
    instanceId,
    runS4: false,
    disableWal: false,
    flushIntervalMs: 999999,
    batchMs: 10,
    walFsyncInterval: 20
  });

  async function boot(walDir, instanceId) {
    const engine = createEngine(makeOpts(walDir, instanceId));
    engine.register({ name: 'g.demo', kind: 'gauge', labelNames: [] });
    const series = engine.ensureSeries('g.demo', {});
    await engine.start();
    return { engine, series };
  }

  async function crash(engine) {
    clearInterval(engine._flushTimer);
    clearInterval(engine._rollupTimer);
    await engine._worker.terminate();
  }

  it('flush without storage does not checkpoint/truncate; gauge survives restart', async () => {
    const walDir = tmpDir('gauge-flush-');
    const { engine, series } = await boot(walDir, 'wc1');
    engine.set(series.id, 42);
    await sleep(100); // let worker WalWriter drain ring -> wal.log

    await engine.flushToStorage();
    await sleep(20);

    const cpPath = path.join(walDir, 'wc1', 'checkpoint.json');
    const walPath = path.join(walDir, 'wc1', 'wal.log');
    // No durable store: checkpoint must not be persisted and WAL must be intact.
    expect(fs.existsSync(cpPath)).to.equal(false);
    expect(fs.statSync(walPath).size).to.be.greaterThan(0);
    await crash(engine);

    const { engine: engine2, series: series2 } = await boot(walDir, 'wc1');
    const gauge = engine2.aggregator.getGauge(series2.id);
    expect(gauge).to.be.ok;
    expect(gauge.last).to.equal(42);
    expect(engine2._workerReplay.applied).to.equal(1);
    await crash(engine2);
  });

  it('gauge survives repeated restarts without storage (replay must not advance checkpoint)', async () => {
    const walDir = tmpDir('gauge-multi-');
    {
      const { engine, series } = await boot(walDir, 'wc2');
      engine.set(series.id, 42);
      await sleep(100);
      await crash(engine);
    }
    // Two successive boots used to lose the gauge: the first replay persisted
    // the checkpoint, so the second boot's readAfter(checkpoint) found nothing.
    for (let i = 0; i < 2; i += 1) {
      const { engine, series } = await boot(walDir, 'wc2');
      const gauge = engine.aggregator.getGauge(series.id);
      expect(gauge, `boot ${i + 2} gauge`).to.be.ok;
      expect(gauge.last).to.equal(42);
      expect(engine._workerReplay.applied).to.equal(1);
      await crash(engine);
    }
    // Still no durable checkpoint file after multiple replays.
    expect(fs.existsSync(path.join(walDir, 'wc2', 'checkpoint.json'))).to.equal(false);
  });

  it('replayWalInto with persistCheckpoint:false never writes the checkpoint', async () => {
    const ts = Date.now();
    let persisted = false;
    const wal = {
      checkpointSequence: 5, // a stale on-disk checkpoint from a prior durable config
      corruptSegments: 0,
      readAfter: async () => ({
        records: [
          { seq: 6, ts, seriesKey: 'g|x', kind: 'gauge', payload: { last: 7, ts } }
        ],
        corruptWindows: [],
        skipped: [],
        truncated: false
      }),
      persistCheckpoint: async () => {
        persisted = true;
      }
    };
    const applied = [];
    const aggregator = {
      applyDelta: (...args) => applied.push(args),
      markUnrecoverable: () => {},
      markAllActiveUnrecoverable: () => {}
    };
    const out = await replayWalInto({
      wal,
      aggregator,
      timeWheel: new TimeWheel(),
      checkpointSequence: 0,
      persistCheckpoint: false
    });
    expect(out.applied).to.equal(1);
    expect(applied).to.have.length(1);
    // Stale disk checkpoint ignored, no new checkpoint advanced/persisted.
    expect(out.checkpointSequence).to.equal(0);
    expect(persisted).to.equal(false);
  });
});
