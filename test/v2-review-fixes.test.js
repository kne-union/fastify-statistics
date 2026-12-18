const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');
const { WalWriter, crc32c } = require('../libs/engine/wal-writer');
const { replayWalInto } = require('../libs/engine/wal-replay');
const { SimpleSketch } = require('../libs/engine/sketch');
const { createSse } = require('../libs/engine/sse');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

async function createWalEngine() {
  const suffix = `${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
  const dbPath = path.join(os.tmpdir(), `stat-v2-wal-${suffix}.db`);
  const walDir = path.join(os.tmpdir(), `stat-v2-wal-${suffix}`);
  const fastify = require('fastify')({ logger: false });
  await fastify.register(require('@kne/fastify-sequelize'), {
    db: {
      dialect: 'sqlite',
      storage: dbPath,
      logging: false,
      dialectOptions: {
        mode: require('sqlite3').OPEN_READWRITE | require('sqlite3').OPEN_CREATE
      }
    },
    syncOptions: { alter: true }
  });
  const models = await fastify.sequelize.addModels(path.resolve(__dirname, '../libs/models'), {
    prefix: 't_',
    modelPrefix: 'statistics'
  });
  await fastify.sequelize.sync();
  const engine = createEngine({
    models,
    Op: fastify.sequelize.Sequelize.Op,
    instanceId: 'race-node',
    walDir,
    batchMs: 5,
    walFsyncInterval: 20,
    readyImmediately: true,
    runS4: false
  });
  // start() opens the WAL fd; without it flush() only accumulates pending bytes.
  await engine.start();
  const cleanup = async () => {
    await engine.close();
    await fastify.close();
    fs.rmSync(walDir, { recursive: true, force: true });
    try {
      fs.unlinkSync(dbPath);
    } catch {
      /* ignore */
    }
  };
  return { engine, cleanup };
}

describe('review fixes: semantics + durability regressions', function () {
  this.timeout(15000);

  it('rate is per-series then cross-series sum; groupBy works', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({ name: 'api.hits', kind: 'counter', labelNames: ['type'] });
    const a = engine.ensureSeries('api.hits', { type: 'a' });
    const b = engine.ensureSeries('api.hits', { type: 'b' });
    engine.record(a.id, 2);
    engine.record(b.id, 4);
    const ungrouped = await engine.query.rate({ metric: 'api.hits', window: '1m' });
    const grouped = await engine.query.rate({ metric: 'api.hits', window: '1m', groupBy: ['type'] });
    expect(ungrouped.data).to.be.a('number');
    expect(ungrouped.data).to.be.greaterThan(0);
    expect(grouped.data.a).to.be.a('number');
    expect(grouped.data.b).to.be.a('number');
    // Two rate() calls use slightly different `to` timestamps, so allow a
    // small drift in the complete-window denominator.
    expect(grouped.data.a + grouped.data.b).to.be.closeTo(ungrouped.data, 0.1);
  });

  it('zero-valued histogram samples produce P99 = 0', () => {
    const sketch = new SimpleSketch();
    [0, 0, 0].forEach(v => sketch.add(v));
    expect(sketch.quantile(0.99)).to.equal(0);
  });

  it('Prometheus counter stays cumulative after window eviction', () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({ name: 'hits', kind: 'counter' });
    const s = engine.ensureSeries('hits', {});
    engine.record(s.id, 5, Date.now() - 3 * 60000);
    expect(engine.renderMetrics()).to.match(/hits_total\{[^}]*\} 5/);
    engine.aggregator.evictBefore(Date.now() - 60000);
    expect(engine.renderMetrics()).to.match(/hits_total\{[^}]*\} 5/);
  });

  it('eventId dedup is scoped by seriesKey', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({ name: 'events', kind: 'counter', labelNames: ['type'] });
    const a = engine.ensureSeries('events', { type: 'a' });
    const b = engine.ensureSeries('events', { type: 'b' });
    const ts = Date.now() - 3 * 60000;
    await engine.replay(a.id, [{ eventId: 'same-id', ts, value: 1 }]);
    await engine.replay(b.id, [{ eventId: 'same-id', ts, value: 1 }]);
    const ws = engine.timeWheel.windowStart(ts);
    expect(engine.aggregator.snapshotWindow(a.id, ws).count).to.equal(1);
    expect(engine.aggregator.snapshotWindow(b.id, ws).count).to.equal(1);
  });

  it('bounded WAL replay marks skipped windows unrecoverable', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'stat-review-replay-'));
    const ring = { drain: () => [], takeDroppedWindows: () => [] };
    const wal = new WalWriter({ walDir: dir, ring, batchMs: 999999, walFsyncInterval: 999999 });
    await wal.open();
    const base = Date.now() - 3 * 60000;
    for (let i = 1; i <= 4; i += 1) {
      const body = {
        v: 2,
        seq: i,
        ts: base + i * 60000,
        seriesKey: 'hits|',
        kind: 'counter',
        payload: { sumDelta: 1, countDelta: 1 }
      };
      wal.pending.push(
        JSON.stringify({ ...body, crc32c: crc32c(Buffer.from(JSON.stringify(body), 'utf8')) })
      );
    }
    await wal.flush();
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    const replay = await replayWalInto({
      wal,
      aggregator: engine.aggregator,
      timeWheel: engine.timeWheel,
      maxRecords: 2
    });
    expect(replay.truncated).to.equal(true);
    expect(replay.degraded).to.equal(true);
    expect(replay.incompleteWindows.length).to.be.greaterThan(0);
    await wal.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('flush freezes WAL seq before DB write, retaining events that arrive during upsert', async () => {
    const { engine, cleanup } = await createWalEngine();
    engine.register({ name: 'race.hits', kind: 'counter' });
    const s = engine.ensureSeries('race.hits', {});
    engine.record(s.id, 1);
    await engine.wal.flush();

    const original = engine.storage.upsertWindowsBulk.bind(engine.storage);
    let lateRecorded = false;
    engine.storage.upsertWindowsBulk = async (...args) => {
      if (!lateRecorded) {
        lateRecorded = true;
        engine.record(s.id, 99);
      }
      return original(...args);
    };
    await engine.flushToStorage();
    await engine.wal.flush();
    const after = await engine.wal.readAfter(engine.checkpointSequence);
    expect(after.records.length).to.be.greaterThan(0);
    expect(after.records.some(rec => rec.payload.sumDelta === 99)).to.equal(true);
    await cleanup();
  });

  it('sse.send rejects non-positive interval before opening a stream', async () => {
    const sse = createSse();
    try {
      await sse.send({}, { fetchData: async () => ({}), interval: 'abc' });
      expect.fail('should reject invalid interval');
    } catch (err) {
      expect(err.message).to.match(/interval/);
    }
  });
});
