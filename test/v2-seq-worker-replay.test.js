const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');
const { WalWriter, crc32c } = require('../libs/engine/wal-writer');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const tmpDir = prefix => fs.mkdtempSync(path.join(os.tmpdir(), prefix));

function walRecord(seq) {
  const body = {
    v: 2,
    seq,
    ts: 1700000000000 + seq * 1000,
    seriesKey: 'hits|',
    kind: 'counter',
    payload: { countDelta: 1, sumDelta: 1 }
  };
  return {
    ...body,
    crc32c: crc32c(Buffer.from(JSON.stringify(body), 'utf8'))
  };
}

describe('WAL seq monotonicity + worker replay (data-loss regressions)', function () {
  this.timeout(15000);

  it('seq never regresses below checkpoint after truncate + restart', async () => {
    const dir = tmpDir('seq-monotonic-');
    const ring = { drain: () => [], takeDroppedWindows: () => [] };
    const mk = () => new WalWriter({ walDir: dir, ring, batchMs: 99999, walFsyncInterval: 99999 });

    let wal = mk();
    await wal.open();
    for (let i = 1; i <= 5; i += 1) wal.pending.push(JSON.stringify(walRecord(i)));
    await wal.flush();
    await wal.persistCheckpoint(5);
    await wal.truncateThrough(5); // keeps 0 records -> file is empty
    await wal.close();

    // Restart with an empty WAL file: seq must continue from the durable checkpoint.
    wal = mk();
    await wal.open();
    expect(wal.checkpointSequence).to.equal(5);
    expect(wal.seq).to.be.at.least(5);
    for (let i = 0; i < 3; i += 1) {
      wal.seq += 1;
      wal.pending.push(JSON.stringify(walRecord(wal.seq)));
    }
    await wal.flush();
    await wal.close();

    // Second restart: the 3 new records must be replayable, not filtered by checkpoint.
    wal = mk();
    await wal.open();
    const replayed = await wal.readAfter(wal.checkpointSequence);
    expect(replayed.records.map(r => r.seq)).to.deep.equal([6, 7, 8]);
    await wal.close();
  });

  it('worker-exclusive replays WAL into slots and mirrors them for queries after crash', async () => {
    const walDir = tmpDir('worker-replay-');
    const opts = () => ({
      threadingModel: 'worker-exclusive',
      walDir,
      instanceId: 'w1',
      runS4: false,
      disableWal: false,
      flushIntervalMs: 999999,
      batchMs: 10,
      walFsyncInterval: 20
    });

    let engine = createEngine(opts());
    engine.register({ name: 'rep.hits', kind: 'counter', labelNames: [] });
    let series = engine.ensureSeries('rep.hits', {});
    await engine.start();
    const now = Date.now();
    for (let i = 0; i < 3; i += 1) engine.record(series.id, 2, now);
    await sleep(100); // let the worker's WalWriter flush ring -> wal.log

    // Simulate a crash: no flush, no close — terminate the worker directly.
    clearInterval(engine._flushTimer);
    clearInterval(engine._rollupTimer);
    await engine._worker.terminate();

    // Fresh engine, same walDir/instanceId/series: worker must replay into its own
    // slots, and the main-thread mirror (used by QueryEngine) must see them too.
    engine = createEngine(opts());
    engine.register({ name: 'rep.hits', kind: 'counter', labelNames: [] });
    series = engine.ensureSeries('rep.hits', {});
    await engine.start();

    expect(engine._workerReplay).to.be.ok;
    expect(engine._workerReplay.applied).to.equal(3);

    const ws = engine.timeWheel.windowStart(now);
    const snap = engine.aggregator.snapshotWindow(series.id, ws);
    expect(snap).to.be.ok;
    expect(snap.sum).to.equal(6); // 3 events x 2, mirrored from worker replay

    const total = await engine.query.total({ metric: 'rep.hits', from: ws, to: ws + 60000 });
    expect(total.data).to.equal(6);
    await engine.close();
  });

  it('worker series sync succeeds: record reaches worker WAL (getSeriesById must not throw)', async () => {
    const walDir = tmpDir('worker-sync-');
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      instanceId: 'w2',
      runS4: false,
      disableWal: false,
      flushIntervalMs: 999999,
      batchMs: 10,
      walFsyncInterval: 20
    });
    engine.register({ name: 'sync.hits', kind: 'counter', labelNames: [] });
    const series = engine.ensureSeries('sync.hits', {});
    await engine.start();
    engine.record(series.id, 1, Date.now());
    await sleep(80);
    // Before the syncSeries fix, getSeriesById() threw on first sync, the worker
    // registry stayed empty, record() silently failed, and wal.log stayed 0 bytes.
    const walFile = path.join(walDir, 'w2', 'wal.log');
    expect(fs.existsSync(walFile)).to.equal(true);
    expect(fs.statSync(walFile).size).to.be.greaterThan(0);
    await engine.close();
  });
});
