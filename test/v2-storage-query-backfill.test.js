const { expect } = require('chai');
const path = require('node:path');
const fs = require('node:fs');
const os = require('node:os');
const { createEngine } = require('../libs/engine/create-engine');

async function createSqliteEngine() {
  const dbPath = path.join(os.tmpdir(), `stat-v2-${Date.now()}.db`);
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
    instanceId: 'node-1',
    disableWal: true,
    readyImmediately: true,
    runS4: false
  });
  engine.register({
    name: 'interview.completed',
    kind: 'counter',
    labelNames: ['projectId', 'scene']
  });
  const cleanup = async () => {
    await engine.close();
    await fastify.close();
    try {
      fs.unlinkSync(dbPath);
    } catch {
      /* ignore */
    }
  };
  return { engine, cleanup, fastify };
}

describe('P1 storage + query + backfill', function () {
  this.timeout(15000);

  it('flush + query.total across instance rows', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    const s = engine.ensureSeries('interview.completed', {
      projectId: 'p-1',
      scene: 'interview'
    });
    const now = Date.now();
    engine.record(s.id, 5, now);
    await engine.flushToStorage();
    const res = await engine.query.total({
      metric: 'interview.completed',
      from: now - 60 * 60 * 1000,
      to: now + 60 * 1000,
      labels: { scene: 'interview' }
    });
    expect(res.data).to.be.at.least(5);
    expect(res.completeness).to.equal('complete');
    await cleanup();
  });

  it('rollup lease CAS: second instance blocked until release', async () => {
    const { engine: engineA, cleanup, fastify } = await createSqliteEngine();
    engineA.lease.instanceId = 'node-1';
    const engineB = createEngine({
      models: engineA.storage.models,
      Op: fastify.sequelize.Sequelize.Op,
      instanceId: 'node-2',
      leaseKey: 'default',
      disableWal: true,
      readyImmediately: true,
      runS4: false
    });
    expect(await engineA.lease.tryAcquire()).to.equal(true);
    expect(await engineB.lease.tryAcquire()).to.equal(false);
    await engineA.lease.release();
    expect(await engineB.lease.tryAcquire()).to.equal(true);
    await engineB.lease.release();
    await cleanup();
  });

  it('query.total does not double-count memory + flushed window', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    const s = engine.ensureSeries('interview.completed', {
      projectId: 'p-1',
      scene: 'interview'
    });
    const now = Date.now();
    engine.record(s.id, 10, now);
    await engine.flushToStorage();
    engine.record(s.id, 3, now);
    const res = await engine.query.total({
      metric: 'interview.completed',
      from: now - 60 * 60 * 1000,
      to: now + 60 * 1000,
      labels: { scene: 'interview' }
    });
    expect(res.data).to.equal(13);
    await cleanup();
  });

  it('watermark rewind/forbid/advanceRollupFromWatermarks', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    const s = engine.ensureSeries('interview.completed', {
      projectId: 'p-wm',
      scene: 'interview'
    });
    const now = Date.now();
    const hour = Math.floor((now - 3 * 3600000) / 3600000) * 3600000;
    await engine.importWindows([
      {
        seriesKey: s.seriesKey,
        level: '1m',
        windowStart: hour,
        atomicValues: { sum: 2, count: 2 },
        completeness: 'complete',
        instanceId: 'node-1'
      },
      {
        seriesKey: s.seriesKey,
        level: '1m',
        windowStart: hour + 60000,
        atomicValues: { sum: 3, count: 3 },
        completeness: 'complete',
        instanceId: 'node-1'
      }
    ]);
    await engine.setWatermark('5m', hour, { force: true });
    const skipped = await engine.setWatermark('5m', hour - 300000, { force: false });
    expect(skipped.skipped).to.equal(true);
    const adv = await engine.advanceRollupFromWatermarks({
      to: hour + 10 * 60000,
      levels: ['5m']
    });
    expect(adv.steps[0].skipped).to.equal(false);
    expect(await engine.getWatermark('5m')).to.be.above(hour);
    await cleanup();
  });

  it('importWindows 1h readable when query picker selects 1m', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    const s = engine.ensureSeries('interview.completed', {
      projectId: 'p-hist',
      scene: 'interview'
    });
    const hour = Date.UTC(2026, 0, 1, 0, 0, 0);
    await engine.importWindows([
      {
        seriesKey: s.seriesKey,
        level: '1h',
        windowStart: hour,
        atomicValues: { sum: 9, count: 9 },
        completeness: 'complete',
        instanceId: 'backfill'
      }
    ]);
    const res = await engine.query.total({
      metric: 'interview.completed',
      from: hour,
      to: hour + 3600000,
      labels: { projectId: 'p-hist' }
    });
    expect(res.data).to.equal(9);
    expect(res.level).to.equal('1h');
    await cleanup();
  });

  it('importWindows + rebuildRollup', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    const s = engine.ensureSeries('interview.completed', {
      projectId: 'p-1',
      scene: 'interview'
    });
    const hour = Date.UTC(2026, 10, 1, 10, 0, 0);
    await engine.lease.tryAcquire();
    await engine.importWindows([
      {
        seriesKey: s.seriesKey,
        level: '1h',
        windowStart: hour,
        atomicValues: { sum: 42, count: 42 },
        completeness: 'complete',
        instanceId: 'backfill'
      },
      {
        seriesKey: s.seriesKey,
        level: '1h',
        windowStart: hour + 3600000,
        atomicValues: { sum: 8, count: 8 },
        completeness: 'complete',
        instanceId: 'backfill'
      }
    ]);
    await engine.rebuildRollup({
      from: hour,
      to: hour + 48 * 3600000,
      levels: ['1d']
    });
    const dayStart = Date.UTC(2026, 10, 1);
    const rows = await engine.storage.queryWindows({
      seriesKeys: [s.seriesKey],
      level: '1d',
      from: dayStart,
      to: hour + 48 * 3600000
    });
    expect(rows.length).to.be.greaterThan(0);
    const merged = engine.storage.mergeRows(rows);
    expect(merged[0].sum).to.equal(50);
    await cleanup();
  });

  it('backfill.fromPages windows mode', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    engine.ensureSeries('interview.completed', { projectId: 'p-9', scene: 'interview' });
    const from = Date.UTC(2026, 8, 1);
    const to = Date.UTC(2026, 8, 2);
    const pages = [
      [
        { project_id: 'p-9', window_start: from, cnt: 3 },
        { project_id: 'p-9', window_start: from + 3600000, cnt: 4 }
      ]
    ];
    let pageIdx = 0;
    await engine.lease.tryAcquire();
    const result = await engine.backfill.fromPages({
      mode: 'windows',
      metric: 'interview.completed',
      level: '1h',
      from,
      to,
      fetchPage: async () => {
        const rows = pages[pageIdx] || [];
        pageIdx += 1;
        return { rows, nextCursor: null, done: true };
      },
      mapRow: row => ({
        labels: { projectId: row.project_id, scene: 'interview' },
        windowStart: row.window_start,
        atomicValues: { sum: row.cnt, count: row.cnt }
      }),
      rebuild: false
    });
    expect(result.imported).to.equal(2);
    const total = await engine.query.total({
      metric: 'interview.completed',
      from,
      to,
      labels: { projectId: 'p-9' }
    });
    expect(total.data).to.equal(7);
    await cleanup();
  });

  it('query.rate rejects gauge', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    engine.register({ name: 'queue.depth', kind: 'gauge', labelNames: ['queue'] });
    engine.ensureSeries('queue.depth', { queue: 'a' });
    try {
      await engine.query.rate({ metric: 'queue.depth', window: '5m' });
      expect.fail('should throw');
    } catch (err) {
      expect(err.code).to.equal('E_KIND_MISMATCH');
    }
    await cleanup();
  });

  it('E_BACKFILL_OVERLAP when online data exists', async () => {
    const { engine, cleanup } = await createSqliteEngine();
    const s = engine.ensureSeries('interview.completed', {
      projectId: 'p-1',
      scene: 'interview'
    });
    const from = Date.UTC(2026, 8, 1);
    const to = Date.UTC(2026, 8, 2);
    await engine.importWindows([
      {
        seriesKey: s.seriesKey,
        level: '1h',
        windowStart: from,
        atomicValues: { sum: 1, count: 1 },
        instanceId: 'node-1'
      }
    ]);
    try {
      await engine.backfill.fromPages({
        mode: 'windows',
        metric: 'interview.completed',
        level: '1h',
        from,
        to,
        fetchPage: async () => ({ rows: [], done: true }),
        mapRow: () => ({})
      });
      expect.fail('should throw');
    } catch (err) {
      expect(err.code).to.equal('E_BACKFILL_OVERLAP');
    }
    await cleanup();
  });
});
