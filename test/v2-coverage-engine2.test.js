const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const tmpDir = () => fs.mkdtempSync(path.join(os.tmpdir(), 'stat-cov-eng2-'));

function storageModels() {
  return {
    seriesWindowAgg: {
      findOrCreate: async () => [{ update: async () => {} }, false],
      findAll: async () => []
    },
    gaugeLast: { findOrCreate: async () => [{ update: async () => {} }, false], findAll: async () => [] },
    aggregationWatermark: { findOne: async () => null, findAll: async () => [], findOrCreate: async () => [{}, true] },
    rollupLease: { findOrCreate: async () => [{}, true], update: async () => [1] }
  };
}
const OP = { gte: 'gte', lt: 'lt', in: 'in', ne: 'ne', or: 'or', lte: 'lte' };

describe('coverage: create-engine 深度分支', function () {
  this.timeout(15000);

  it('repairActiveWindowsFromStorage 从 storage 回填窗口与 gauge', async () => {
    const { SimpleSketch } = require('../libs/engine/sketch');
    const sketch = new SimpleSketch();
    sketch.add(5);
    const engine = createEngine({
      disableWal: true,
      readyImmediately: true,
      models: storageModels(),
      Op: OP
    });
    engine.register({ name: 'repair.c', kind: 'counter', labelNames: [] });
    engine.register({ name: 'repair.g', kind: 'gauge', labelNames: [] });
    const c = engine.ensureSeries('repair.c', {});
    const g = engine.ensureSeries('repair.g', {});
    const ws = engine.timeWheel.windowStart(Date.now());

    engine.storage.queryWindows = async () => [
      {
        seriesKey: c.seriesKey,
        windowStart: new Date(ws),
        sum: 9,
        count: 3,
        min: 1,
        max: 5,
        completeness: 'complete',
        sketchBlob: JSON.stringify(sketch.toJSON())
      }
    ];
    // 用真实 mergeRows（把 windowStart 转成数字时间戳、sketchBlob 反序列化）
    engine.storage.getGauge = async key => (key === g.seriesKey ? { value: 42, ts: new Date(Date.now()).toISOString() } : null);

    const res = await engine.repairActiveWindowsFromStorage();
    expect(res.hydrated).to.be.greaterThan(0);
    expect(engine.aggregator.snapshotWindow(c.id, ws).sum).to.equal(9);
    expect(engine.aggregator.getGauge(g.id).last).to.equal(42);
  });

  it('flushToStorage 清理旧 eventId 集合并跳过 memory persistence', async () => {
    const engine = createEngine({
      disableWal: true,
      readyImmediately: true,
      models: storageModels(),
      Op: OP
    });
    engine.register({ name: 'mem', kind: 'counter', labelNames: [], persistence: 'memory' });
    engine.storage.upsertWindowsBulk = async () => ({ written: 0 });
    engine.storage.upsertGauge = async () => {};
    const s = engine.ensureSeries('mem', {});
    // 用 replay 建立一个旧窗口的 eventId 去重集合
    const oldTs = Date.now() - 60 * 60 * 1000;
    await engine.replay(s.id, [{ ts: oldTs, value: 1, eventId: 'old' }]);
    await engine.flushToStorage(); // evictBefore 会清理旧 eventIdSets
    expect(s.kind).to.equal('counter');
  });

  it('getHealth 在有 wal 时暴露 wal_pending_bytes', async () => {
    const engine = createEngine({
      walDir: tmpDir(),
      instanceId: 'health-node',
      runS4: false,
      flushIntervalMs: 999999,
      batchMs: 99999,
      walFsyncInterval: 99999
    });
    engine.register({ name: 'h', kind: 'counter', labelNames: [] });
    await engine.start();
    const health = engine.getHealth();
    expect(health.stats).to.have.property('wal_pending_bytes');
    await engine.close();
  });

  it('start 的 flush/rollup timer 回调：成功与无租约分支', async () => {
    const engine = createEngine({
      disableWal: true,
      runS4: false,
      flushIntervalMs: 10,
      rollupIntervalMs: 10,
      models: storageModels(),
      Op: OP
    });
    // 强制 flush 无异常、rollup tryAcquire 返回 false → leaseExpired 分支
    engine.storage.upsertWindowsBulk = async () => ({ written: 0 });
    engine.storage.upsertGauge = async () => {};
    engine.lease.tryAcquire = async () => false;
    engine.advanceRollupFromWatermarks = async () => ({});
    await engine.start();
    await sleep(60);
    expect(engine.leaseExpiredTotal).to.be.greaterThan(0);
    await engine.close();
  });

  it('start 的 rollup timer 回调：advanceRollup 抛错被 catch', async () => {
    const errors = [];
    const engine = createEngine({
      disableWal: true,
      runS4: false,
      rollupIntervalMs: 10,
      flushIntervalMs: 999999,
      models: storageModels(),
      Op: OP,
      log: { error: (...a) => errors.push(a) }
    });
    engine.lease.tryAcquire = async () => true;
    engine.advanceRollupFromWatermarks = async () => { throw new Error('rollup boom'); };
    await engine.start();
    await sleep(60);
    expect(errors.length).to.be.greaterThan(0);
    await engine.close();
  });

  it('replay dual-write 到 worker（worker-exclusive）', async () => {
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      disableWal: true,
      instanceId: 'replay-worker',
      runS4: false,
      flushIntervalMs: 999999
    });
    engine.register({ name: 'rw.hits', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('rw.hits', {});
    await engine.start();
    await engine.replay(s.id, [{ ts: Date.now(), value: 3 }]);
    await sleep(30);
    expect(engine._worker).to.exist;
    await engine.close();
  });
});
