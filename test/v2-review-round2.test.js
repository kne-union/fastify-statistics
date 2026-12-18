const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { EventEmitter } = require('node:events');
const { createEngine } = require('../libs/engine/create-engine');
const { QueryEngine } = require('../libs/engine/query');
const { Registry } = require('../libs/engine/registry');
const { Aggregator } = require('../libs/engine/aggregator');
const { TimeWheel } = require('../libs/engine/time-wheel');
const { evalExpr } = require('../libs/engine/rules');
const { createSse } = require('../libs/engine/sse');
const { codes } = require('../libs/engine/errors');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const tmpDir = prefix => fs.mkdtempSync(path.join(os.tmpdir(), prefix));
const OP = { gte: 'gte', lt: 'lt', in: 'in', ne: 'ne', or: 'or', lte: 'lte' };

describe('review round 2: query / rules 修复', function () {
  this.timeout(10000);

  function querySetup(storage) {
    const registry = new Registry();
    const timeWheel = new TimeWheel();
    const agg = new Aggregator({ registry, timeWheel });
    const query = new QueryEngine({ registry, aggregator: agg, timeWheel, storage });
    return { registry, timeWheel, agg, query };
  }

  it('rate 对内存窗口按 activeLevel 计时（长窗口不会放大分母）', async () => {
    const realNow = Date.now;
    const fixedNow = Date.UTC(2026, 5, 15, 10, 5, 0);
    Date.now = () => fixedNow;
    try {
      const { registry, agg, query } = querySetup(null);
      registry.register({ name: 'c', kind: 'counter', labelNames: [] });
      const s = registry.registerSeries({ name: 'c', labels: {} });
      // 6 个完整 1m 窗口，每窗 sum=60 → 360 事件 / 360s = rate 1
      for (let i = 1; i <= 6; i += 1) {
        const ws = fixedNow - i * 60000;
        agg.slots.set(`${s.id}:${ws}`, {
          kind: 'counter',
          count: 1,
          sum: 60,
          min: 60,
          max: 60,
          incomplete: false
        });
      }
      const res = await query.rate({ metric: 'c', window: '1d' });
      expect(res.level).to.equal('5m'); // 长窗口 picker 选粗级别
      expect(res.data).to.be.closeTo(1, 1e-9);
    } finally {
      Date.now = realNow;
    }
  });

  it('内存槽 unrecoverable 让结果 completeness 升级为 unrecoverable', async () => {
    const { registry, agg, query } = querySetup(null);
    registry.register({ name: 'c', kind: 'counter', labelNames: [] });
    const s = registry.registerSeries({ name: 'c', labels: {} });
    const now = Date.now();
    const ws = query.timeWheel.windowStart(now);
    agg.record(s.id, 4, now);
    agg.markUnrecoverable(s.seriesKey, ws);
    const res = await query.total({ metric: 'c', from: ws, to: ws + 60000 });
    expect(res.data).to.equal(0);
    expect(res.completeness).to.equal('unrecoverable');
    expect(res.unrecoverableWindows).to.have.length(1);
  });

  it('current 支持 at 历史时间点（不刷新 provider、忽略更晚样本）', async () => {
    const { registry, agg, query } = querySetup({
      getGauge: async () => ({ value: 99, ts: new Date(3000).toISOString() })
    });
    let providerCalls = 0;
    registry.register({
      name: 'g',
      kind: 'gauge',
      labelNames: [],
      staleness: '5m',
      provider: async () => {
        providerCalls += 1;
        return { snapshotAt: Date.now(), values: [{ labels: {}, value: 1 }] };
      }
    });
    const s = registry.registerSeries({ name: 'g', labels: {} });
    agg.set(s.id, 10, 1000);

    const past = await query.current({ metric: 'g', at: 1500 });
    expect(past.data).to.equal(10);
    expect(past.asOf).to.equal(1000);
    expect(providerCalls).to.equal(0);

    const beforeAll = await query.current({ metric: 'g', at: 500 });
    expect(beforeAll.data).to.equal(null);
    expect(beforeAll.stale).to.equal(true);

    agg.set(s.id, 20, 2000);
    const later = await query.current({ metric: 'g', at: 2500 });
    expect(later.data).to.equal(20);
    expect(later.asOf).to.equal(2000);
    expect(providerCalls).to.equal(0);

    try {
      await query.current({ metric: 'g', at: 'not-a-date' });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_QUERY_RANGE_TOO_LARGE);
    }
  });

  it('rules sum/mul/div/clamp 支持 groupBy 对象型 data', async () => {
    const q = {
      rate: async () => ({ data: { a: 2, b: 4 } }),
      total: async () => ({ data: { a: 5, b: 0 } }),
      current: async () => ({ data: { a: 10, b: 2 } }),
      quantile: async () => ({ data: 2 })
    };
    const ctx = { query: q };
    expect(
      (await evalExpr({ op: 'sum', args: [{ op: 'rate' }, { op: 'total' }] }, ctx)).data
    ).to.deep.equal({ a: 7, b: 4 });
    expect(
      (await evalExpr({ op: 'mul', args: [{ op: 'rate' }, { op: 'quantile' }] }, ctx)).data
    ).to.deep.equal({ a: 4, b: 8 });
    expect(
      (await evalExpr({ op: 'div', args: [{ op: 'rate' }, { op: 'total' }] }, ctx)).data
    ).to.deep.equal({ a: 0.4, b: null });
    expect(
      (await evalExpr({ op: 'clamp', min: 3, max: 5, args: [{ op: 'current' }] }, ctx)).data
    ).to.deep.equal({ a: 5, b: 3 });
  });
});

describe('review round 2: 引擎 / worker 一致性修复', function () {
  this.timeout(20000);

  it('flush 期间到达的事件既不在快照也不在 checkpoint 中', async () => {
    const walDir = tmpDir('r2-boundary-');
    const upserted = [];
    const engine = createEngine({
      walDir,
      instanceId: 'bf1',
      runS4: false,
      flushIntervalMs: 999999,
      batchMs: 10,
      walFsyncInterval: 10,
      models: {},
      Op: OP
    });
    engine.storage.queryWindows = async () => [];
    engine.storage.mergeRows = rows => rows;
    engine.storage.getGauge = async () => null;
    engine.storage.getWatermark = async () => null;
    engine.storage.setWatermark = async () => ({ skipped: false });
    engine.storage.upsertWindowsBulk = async rows => {
      upserted.push(...rows);
    };
    engine.storage.upsertGauge = async () => {};
    engine.lease.release = async () => {};
    engine.register({ name: 'bf.c', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('bf.c', {});
    await engine.start();
    const now = Date.now();
    engine.record(s.id, 1, now);

    const origFlush = engine.wal.flush.bind(engine.wal);
    let injected = false;
    engine.wal.flush = async () => {
      const p = origFlush();
      if (!injected) {
        injected = true;
        engine.record(s.id, 5, now); // arrives while wal.flush() is in flight
      }
      return p;
    };
    await engine.flushToStorage();
    expect(upserted).to.have.length(1);
    expect(upserted[0].atomicValues.sum).to.equal(1); // snapshot 与边界一致
    expect(engine.checkpointSequence).to.equal(1);
    const after = await engine.wal.readAfter(1);
    expect(after.records.some(rec => rec.payload.sumDelta === 5)).to.equal(true);
    await engine.wal.close();
  });

  it('重启后 WAL 增量叠加在存储快照上（不丢已 flush 基数）', async () => {
    const suffix = `${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
    const dbPath = path.join(os.tmpdir(), `r2-stat-${suffix}.db`);
    const walDir = tmpDir('r2-restart-');
    const fastifyLib = require('fastify');
    const fastify = fastifyLib({ logger: false });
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
    const mkEngine = () =>
      createEngine({
        models,
        Op: fastify.sequelize.Sequelize.Op,
        instanceId: 'r2-node',
        walDir,
        batchMs: 5,
        walFsyncInterval: 20,
        runS4: false,
        flushIntervalMs: 999999
      });
    try {
      let engine = mkEngine();
      engine.register({ name: 'm', kind: 'counter', labelNames: [] });
      let series = engine.ensureSeries('m', {});
      await engine.start();
      const now = Date.now();
      engine.record(series.id, 10, now);
      await engine.flushToStorage();
      engine.record(series.id, 3, now);
      await engine.wal.flush();
      await sleep(20);
      // Simulate crash: no engine.close()/final flush; only release the timer
      // and close the WAL fd (pending already written above).
      if (engine._flushTimer) clearInterval(engine._flushTimer);
      if (engine._rollupTimer) clearInterval(engine._rollupTimer);
      await engine.wal.close();

      engine = mkEngine();
      engine.register({ name: 'm', kind: 'counter', labelNames: [] });
      series = engine.ensureSeries('m', {});
      await engine.start();
      const res = await engine.query.total({
        metric: 'm',
        from: now - 60000,
        to: now + 60000
      });
      expect(res.data).to.equal(13);
      await engine.close();
    } finally {
      await fastify.close();
      try {
        fs.unlinkSync(dbPath);
      } catch {
        /* ignore */
      }
      fs.rmSync(walDir, { recursive: true, force: true });
    }
  });

  it('worker flush 不把 persistence:memory 序列写入 durable storage', async () => {
    const walDir = tmpDir('r2-wmem-');
    const upserted = [];
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      instanceId: 'wm1',
      runS4: false,
      flushIntervalMs: 999999,
      batchMs: 5,
      walFsyncInterval: 10,
      models: {},
      Op: OP
    });
    engine.storage.queryWindows = async () => [];
    engine.storage.mergeRows = rows => rows;
    engine.storage.getGauge = async () => null;
    engine.storage.getWatermark = async () => null;
    engine.storage.setWatermark = async () => ({ skipped: false });
    engine.storage.upsertWindow = async row => {
      upserted.push(row);
    };
    engine.storage.upsertWindowsBulk = async () => {};
    engine.storage.upsertGauge = async () => {};
    engine.lease.release = async () => {};
    engine.register({ name: 'durable.c', kind: 'counter', labelNames: [] });
    engine.register({ name: 'memory.c', kind: 'counter', labelNames: [], persistence: 'memory' });
    const durable = engine.ensureSeries('durable.c', {});
    const memory = engine.ensureSeries('memory.c', {});
    await engine.start();
    const now = Date.now();
    engine.record(durable.id, 2, now);
    engine.record(memory.id, 7, now);
    await sleep(100);
    await engine.flushToStorage();
    expect(upserted.some(row => row.seriesKey === durable.seriesKey)).to.equal(true);
    expect(upserted.some(row => row.seriesKey === memory.seriesKey)).to.equal(false);
    await engine.close();
  });

  it('worker ring 溢出把窗口标 incomplete 并通过 flush 持久化', async () => {
    const walDir = tmpDir('r2-wdrop-');
    const upserted = [];
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      instanceId: 'wd1',
      runS4: false,
      flushIntervalMs: 999999,
      batchMs: 5,
      walFsyncInterval: 10,
      maxItems: 2,
      models: {},
      Op: OP
    });
    engine.storage.queryWindows = async () => [];
    engine.storage.mergeRows = rows => rows;
    engine.storage.getGauge = async () => null;
    engine.storage.getWatermark = async () => null;
    engine.storage.setWatermark = async () => ({ skipped: false });
    engine.storage.upsertWindow = async row => {
      upserted.push(row);
    };
    engine.storage.upsertWindowsBulk = async () => {};
    engine.storage.upsertGauge = async () => {};
    engine.lease.release = async () => {};
    engine.register({ name: 'drop.c', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('drop.c', {});
    await engine.start();
    const now = Date.now();
    for (let i = 0; i < 20; i += 1) engine.record(s.id, 1, now);
    await sleep(120);
    await engine.flushToStorage();
    const row = upserted.find(r => r.seriesKey === s.seriesKey);
    expect(row).to.be.ok;
    expect(row.completeness).to.equal('incomplete');
    await engine.close();
  });

  it('worker 启动时先 hydrate 存储基线再 replay 增量', async () => {
    const walDir = tmpDir('r2-wbase-');
    const upserted = [];
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      instanceId: 'wb1',
      runS4: false,
      flushIntervalMs: 999999,
      batchMs: 5,
      walFsyncInterval: 10,
      models: {},
      Op: OP
    });
    engine.register({ name: 'base.c', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('base.c', {});
    const now = Date.now();
    const ws = engine.timeWheel.windowStart(now);
    engine.storage.queryWindows = async () => [
      {
        seriesKey: s.seriesKey,
        windowStart: new Date(ws),
        sum: 10,
        count: 1,
        min: 10,
        max: 10,
        completeness: 'complete'
      }
    ];
    engine.storage.mergeRows = rows =>
      rows.map(r => ({ ...r, windowStart: +new Date(r.windowStart), sketch: null }));
    engine.storage.getGauge = async () => null;
    engine.storage.getWatermark = async () => null;
    engine.storage.setWatermark = async () => ({ skipped: false });
    engine.storage.upsertWindow = async row => {
      upserted.push(row);
    };
    engine.storage.upsertWindowsBulk = async () => {};
    engine.storage.upsertGauge = async () => {};
    engine.lease.release = async () => {};
    await engine.start();
    engine.record(s.id, 3, now);
    await sleep(100);
    await engine.flushToStorage();
    const row = upserted.find(r => r.seriesKey === s.seriesKey);
    expect(row).to.be.ok;
    expect(row.atomicValues.sum).to.equal(13);
    await engine.close();
  });

  it('worker start 失败时恢复 engine.wal（finally 保护）', async () => {
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      disableWal: true,
      instanceId: 'wf1',
      runS4: false,
      flushIntervalMs: 999999
    });
    const fakeWal = { marker: true };
    engine.wal = fakeWal;
    engine.registry.validateDerives = () => {
      throw new Error('validate boom');
    };
    let failed = false;
    try {
      await engine.start();
    } catch (err) {
      failed = err.message === 'validate boom';
    }
    expect(failed).to.equal(true);
    expect(engine.wal).to.equal(fakeWal);
    await engine._worker.terminate();
  });

  it('WAL-only 模式清理内存/去重表（缺省 ts 的 replay 也按真实窗口分桶）', async () => {
    const realNow = Date.now;
    let fakeNow = Date.UTC(2026, 5, 15, 10, 0, 0);
    Date.now = () => fakeNow;
    try {
      const engine = createEngine({
        disableWal: true,
        readyImmediately: true,
        runS4: false,
        eventIdMaxKeys: 1,
        lateBucketCount: 1,
        memoryRetentionMs: 60000
      });
      engine.register({ name: 'm', kind: 'counter', labelNames: [] });
      const s = engine.ensureSeries('m', {});
      await engine.replay(s.id, [{ eventId: 'e1' }]); // 无 ts，使用 Date.now()
      fakeNow += 10 * 60000;
      await engine.flushToStorage(); // 无 storage 也必须 pruneMemory
      await engine.replay(s.id, [{ eventId: 'e2' }]); // 去重键被清理后才能写入
      expect(engine.aggregator.listActiveWindows().length).to.equal(1);
    } finally {
      Date.now = realNow;
    }
  });

  it('WAL-only 模式按保留期与字节上限裁剪 WAL', async () => {
    const walDir = tmpDir('r2-walprune-');
    const engine = createEngine({
      walDir,
      instanceId: 'prune1',
      runS4: false,
      flushIntervalMs: 999999,
      batchMs: 5,
      walFsyncInterval: 10,
      walRetentionMs: 20,
      walPruneIntervalMs: 0,
      memoryRetentionMs: 60 * 60 * 1000
    });
    engine.register({ name: 'p.c', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('p.c', {});
    await engine.start();
    engine.record(s.id, 1, Date.now());
    await engine.wal.flush();
    await sleep(40);
    await engine.flushToStorage();
    const walPath = path.join(walDir, 'prune1', 'wal.log');
    expect(fs.existsSync(walPath) && fs.readFileSync(walPath, 'utf8').trim() === '').to.equal(true);
    // retention 未过期时受字节上限限制只保留最新记录
    const walDir2 = tmpDir('r2-walbytes-');
    const engine2 = createEngine({
      walDir: walDir2,
      instanceId: 'prune2',
      runS4: false,
      flushIntervalMs: 999999,
      batchMs: 5,
      walFsyncInterval: 10,
      walRetentionMs: 60 * 60 * 1000,
      walMaxBytes: 10,
      walPruneIntervalMs: 0
    });
    engine2.register({ name: 'p.c', kind: 'counter', labelNames: [] });
    const s2 = engine2.ensureSeries('p.c', {});
    await engine2.start();
    const now = Date.now();
    for (let i = 0; i < 5; i += 1) engine2.record(s2.id, 1, now);
    await engine2.wal.flush();
    await engine2.flushToStorage();
    const lines = fs
      .readFileSync(path.join(walDir2, 'prune2', 'wal.log'), 'utf8')
      .split('\n')
      .filter(Boolean);
    expect(lines).to.have.length(1);
  });
});

describe('review round 2: SSE 断开清理定时器', () => {
  it('客户端断开时清理 pushTimer / timeoutTimer', async () => {
    const raw = new EventEmitter();
    raw.writableEnded = false;
    raw.setHeader = () => {};
    raw.writeHead = () => {};
    raw.write = () => true;
    raw.end = () => {
      raw.writableEnded = true;
    };
    const reply = {
      raw,
      log: { error() {}, warn() {} },
      hijack() {},
      getHeaders() {
        return {};
      }
    };
    const cleared = [];
    const realClearTimeout = global.clearTimeout;
    global.clearTimeout = id => {
      cleared.push(id);
      return realClearTimeout(id);
    };
    try {
      const sse = createSse();
      const ctx = await sse.send(reply, {
        name: 'cleanup',
        fetchData: async () => ({ ok: 1 }),
        interval: 3600,
        heartbeatInterval: 60000,
        maxDuration: 3600000
      });
      cleared.length = 0;
      raw.emit('close'); // 客户端断开 → beginStream 内部 cleanup
      expect(ctx.isConnected()).to.equal(false);
      expect(cleared.length).to.be.at.least(2);
    } finally {
      global.clearTimeout = realClearTimeout;
    }
  });
});
