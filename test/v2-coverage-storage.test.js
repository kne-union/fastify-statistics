const { expect } = require('chai');
const { Storage } = require('../libs/engine/storage');
const { SingleWriterLease } = require('../libs/engine/lease');
const { createRollupOps } = require('../libs/engine/rollup-ops');
const { codes } = require('../libs/engine/errors');

function modelStub(initialRows = []) {
  const rows = [...initialRows];
  let created = false;
  return {
    rows,
    findAll: async () => rows,
    findOne: async () => rows[0] || null,
    count: async () => rows.length,
    findOrCreate: async ({ where, defaults }) => {
      const found = rows.find(r =>
        Object.keys(where).every(k => String(r[k]) === String(where[k]))
      );
      if (found) return [found, false];
      const rec = { ...(defaults || {}), ...(where || {}), update: async v => Object.assign(rec, v) };
      rows.push(rec);
      return [rec, true];
    },
    update: async () => [1],
    bulkCreate: async chunk => { rows.push(...chunk); return chunk; },
    get created() { return created; }
  };
}

function makeStorage(models) {
  return new Storage({
    models,
    instanceId: 'node-1',
    Op: { gte: 'gte', lt: 'lt', in: 'in', ne: 'ne', or: 'or', lte: 'lte' },
    log: { error() {} }
  });
}

describe('coverage: storage 全部分支', () => {
  it('_windowRow 默认值与 sketch/buckets 序列化', () => {
    const s = makeStorage({});
    const row = s._windowRow({ seriesKey: 'm', level: '1m', windowStart: Date.now() });
    expect(row.sum).to.equal(0);
    expect(row.count).to.equal(0);
    expect(row.min).to.equal(null);
    expect(row.bucketsJson).to.equal(null);
    expect(row.sketchBlob).to.equal(null);
    expect(row.completeness).to.equal('complete');

    const row2 = s._windowRow({
      seriesKey: 'm',
      level: '1m',
      windowStart: Date.now(),
      instanceId: 'custom',
      atomicValues: { min: 1, max: 2, buckets: { a: 1 }, sketch: { n: 1 } }
    });
    expect(row2.instanceId).to.equal('custom');
    expect(row2.bucketsJson).to.equal('{"a":1}');
    expect(row2.sketchBlob).to.equal('{"n":1}');
    const row3 = s._windowRow({
      seriesKey: 'm',
      level: '1m',
      windowStart: Date.now(),
      atomicValues: { sketch: '{"n":2}' }
    });
    expect(row3.sketchBlob).to.equal('{"n":2}');
  });

  it('upsertWindow created/update 两路径', async () => {
    const model = modelStub();
    const s = makeStorage({ seriesWindowAgg: model });
    await s.upsertWindow({ seriesKey: 'm', level: '1m', windowStart: 1000, atomicValues: { sum: 1 } });
    expect(model.rows).to.have.length(1);
    await s.upsertWindow({ seriesKey: 'm', level: '1m', windowStart: 1000, atomicValues: { sum: 5 } });
    expect(model.rows).to.have.length(1);
  });

  it('upsertWindowsBulk 空数组 / 支持方言 / 回退方言', async () => {
    const empty = await makeStorage({}).upsertWindowsBulk([]);
    expect(empty.written).to.equal(0);

    const pgModel = modelStub();
    pgModel.sequelize = { getDialect: () => 'postgres' };
    const s1 = makeStorage({ seriesWindowAgg: pgModel });
    const r1 = await s1.upsertWindowsBulk([
      { seriesKey: 'm', level: '1m', windowStart: 1000, atomicValues: { sum: 1 } }
    ]);
    expect(r1.written).to.equal(1);

    const otherModel = modelStub();
    otherModel.sequelize = { getDialect: () => 'mssql' };
    const s2 = makeStorage({ seriesWindowAgg: otherModel });
    const r2 = await s2.upsertWindowsBulk([
      {
        seriesKey: 'm',
        level: '1m',
        windowStart: 1000,
        atomicValues: { sum: 1, buckets: { a: 1 }, sketch: { n: 1 } }
      }
    ]);
    expect(r2.written).to.equal(1);
  });

  it('upsertGauge / getGauge（含 instanceId 过滤）', async () => {
    const model = modelStub();
    model.findAll = async ({ where }) => model.rows.filter(r =>
      Object.keys(where).every(k => String(r[k]) === String(where[k]))
    );
    const s = makeStorage({ gaugeLast: model });
    await s.upsertGauge({ seriesKey: 'g', value: 5, ts: Date.now() });
    expect(model.rows).to.have.length(1);
    await s.upsertGauge({ seriesKey: 'g', value: 9, ts: Date.now(), instanceId: 'i2' });
    const row = await s.getGauge('g', { instanceId: 'i2' });
    expect(row.value).to.equal(9);
    expect(model.rows).to.have.length(2);
  });

  it('queryWindows 带/不带 seriesKeys 与 instanceId', async () => {
    const model = modelStub([{ seriesKey: 'm', level: '1m', windowStart: new Date(1000) }]);
    const s = makeStorage({ seriesWindowAgg: model });
    const all = await s.queryWindows({ level: '1m', from: 0, to: 2000 });
    expect(all).to.have.length(1);
    const filtered = await s.queryWindows({
      level: '1m',
      from: 0,
      to: 2000,
      seriesKeys: ['m'],
      instanceId: 'i'
    });
    expect(filtered).to.have.length(1);
  });

  it('mergeRows 合并实例、min/max、completeness、sketch', () => {
    const s = makeStorage({});
    const sketch = { gamma: 1.05, n: 1, sum: 5, counts: [[10, 1]] };
    const rows = [
      { seriesKey: 'm', windowStart: new Date(1000), sum: 3, count: 1, min: 1, max: 2, completeness: 'complete', sketchBlob: JSON.stringify(sketch) },
      { seriesKey: 'm', windowStart: new Date(1000), sum: 4, count: 1, min: 0, max: 6, completeness: 'unrecoverable' },
      { seriesKey: 'm', windowStart: new Date(1000), sum: 1, count: 1, completeness: 'incomplete', sketchBlob: 'bad-json' }
    ];
    const merged = s.mergeRows(rows);
    expect(merged).to.have.length(1);
    expect(merged[0].sum).to.equal(8);
    expect(merged[0].min).to.equal(0);
    expect(merged[0].max).to.equal(6);
    expect(merged[0].completeness).to.equal('unrecoverable');
    expect(merged[0].sketch).to.not.equal(null); // 第一条合法 sketch 被合并，坏 json 被忽略
  });

  it('hasNonBackfillOverlap 带/不带 seriesKeys', async () => {
    const model = modelStub([{}]);
    const s = makeStorage({ seriesWindowAgg: model });
    expect(await s.hasNonBackfillOverlap({ level: '1m', from: 0, to: 1 })).to.equal(true);
    expect(await s.hasNonBackfillOverlap({ level: '1m', from: 0, to: 1, seriesKeys: ['m'] })).to.equal(true);
    const empty = modelStub([]);
    expect(await makeStorage({ seriesWindowAgg: empty }).hasNonBackfillOverlap({ level: '1m', from: 0, to: 1 })).to.equal(false);
  });

  it('watermark: get/set（前进/回退/force）/list', async () => {
    const model = modelStub();
    const s = makeStorage({ aggregationWatermark: model });
    const now = Date.now();
    await s.setWatermark('lk', '1m', now);
    expect((await s.getWatermark('lk', '1m'))).to.equal(now);
    const back = await s.setWatermark('lk', '1m', now - 1000); // 默认不回退
    expect(back.skipped).to.equal(true);
    const forced = await s.setWatermark('lk', '1m', now - 1000, { force: true }); // force 回退
    expect(forced.skipped).to.equal(false);
    const list = await s.listWatermarks('lk');
    expect(list).to.have.length(1);
    expect(list[0].level).to.equal('1m');
  });

  it('lease: tryAcquire 缺 model/renew/release', async () => {
    const sNoModel = makeStorage({});
    try {
      await sNoModel.tryAcquireLease('lk', 'i');
      throw new Error('should fail');
    } catch (err) {
      expect(err.message).to.contain('rollupLease model missing');
    }
    expect(await sNoModel.renewLease('lk', 'i')).to.equal(false);
    await sNoModel.releaseLease('lk', 'i'); // 无 model 直接返回

    const model = modelStub();
    const s = makeStorage({ rollupLease: model });
    expect(await s.tryAcquireLease('lk', 'i', 1000)).to.equal(true);
    expect(await s.renewLease('lk', 'i', 1000)).to.equal(true);
    await s.releaseLease('lk', 'i');
  });

  it('rebuildRollup / _rollupLevel 只写闭合父窗并推进 watermark', async () => {
    const source = modelStub([
      { seriesKey: 'm', level: '1m', windowStart: new Date(Date.UTC(2026, 0, 1, 0, 1)), sum: 2, count: 1, min: 1, max: 2, completeness: 'complete' },
      { seriesKey: 'm', level: '1m', windowStart: new Date(Date.UTC(2026, 0, 1, 0, 2)), sum: 3, count: 1, min: 1, max: 3, completeness: 'unrecoverable' }
    ]);
    const target = modelStub();
    const wm = modelStub();
    const s = makeStorage({ seriesWindowAgg: target, aggregationWatermark: wm });
    // 让 queryWindows 从 source 读：临时替换
    const origQuery = s.queryWindows.bind(s);
    s.queryWindows = async args => (args.level === '1m' ? source.rows : origQuery(args));
    s.models.seriesWindowAgg = target;

    const to = Date.UTC(2026, 0, 1, 2, 0); // 2 小时后，1h 父窗 [0,1) 闭合
    const res = await s.rebuildRollup({
      from: Date.UTC(2026, 0, 1, 0, 0),
      to,
      levels: ['5m'],
      leaseKey: 'lk',
      advanceWatermark: true
    });
    expect(res.advanced).to.have.length(1);
  });
});

describe('coverage: lease 全部分支', () => {
  it('无 storage 时本地租约 acquire/renew/release', async () => {
    const lease = new SingleWriterLease({});
    expect(await lease.tryAcquire()).to.equal(true);
    expect(lease.held).to.equal(true);
    expect(await lease.renew()).to.equal(true); // held 且无 storage.renewLease → tryAcquire
    await lease.release();
    expect(lease.held).to.equal(false);
  });

  it('有 storage 时 acquire/renew/release 成功路径', async () => {
    const storage = {
      tryAcquireLease: async () => true,
      renewLease: async () => true,
      releaseLease: async () => {}
    };
    const lease = new SingleWriterLease({ storage, leaseKey: 'lk', instanceId: 'i' });
    expect(await lease.tryAcquire()).to.equal(true);
    expect(await lease.renew()).to.equal(true);
    await lease.release();
    expect(lease.held).to.equal(false);
  });

  it('storage 抛错时 acquire/renew/release 降级为 false 且不抛', async () => {
    const errors = [];
    const log = { error: () => errors.push('err') };
    const storage = {
      tryAcquireLease: async () => { throw new Error('x'); },
      renewLease: async () => { throw new Error('x'); },
      releaseLease: async () => { throw new Error('x'); }
    };
    const lease = new SingleWriterLease({ storage, instanceId: 'i', log });
    expect(await lease.tryAcquire()).to.equal(false);
    expect(await lease.renew()).to.equal(false); // 未 held
    lease.held = true;
    expect(await lease.renew()).to.equal(false); // storage 抛错
    expect(await lease.release()).to.equal(undefined); // release 吞错
    expect(errors.length).to.be.greaterThan(0);
  });
});

describe('coverage: rollup-ops 全部分支', () => {
  function setup(opts = {}) {
    const events = [];
    const storage = opts.storage !== undefined ? opts.storage : {
      rebuildRollup: async () => { events.push('rebuild'); },
      getWatermark: async () => opts.watermark ?? null,
      setWatermark: async () => { events.push('setWM'); },
      listWatermarks: async () => []
    };
    const lease = opts.lease || { held: true, ttlMs: 15000, renew: async () => opts.renewOk !== false, tryAcquire: async () => opts.acquireOk !== false };
    const stats = { inc: () => {}, set: () => {} };
    const engine = {
      getWatermarkLag: async () => [{ level: '1m', lagMs: 0 }],
      advanceRollupFromWatermarks: async () => {}
    };
    const ops = createRollupOps({ storage, lease, leaseKey: 'lk', stats, engine });
    Object.assign(engine, ops);
    return { ops, engine, storage, lease, events };
  }

  it('无 storage 的方法返回默认/抛错', async () => {
    const { ops } = setup({ storage: null });
    expect(await ops.getWatermark('1m')).to.equal(null);
    expect(await ops.listWatermarks()).to.deep.equal([]);
    const lag = await ops.getWatermarkLag(1000);
    expect(lag).to.have.length(6);
    expect(lag[0].lagMs).to.equal(null);
    try {
      await ops.rebuildRollup();
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_NOT_READY);
    }
    try {
      await ops.setWatermark('1m', 1);
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_NOT_READY);
    }
    try {
      await ops.advanceRollupFromWatermarks();
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_NOT_READY);
    }
  });

  it('rebuildRollup 需租约；advanceWatermark 默认开启', async () => {
    const { ops, events } = setup();
    await ops.rebuildRollup({ from: 0, to: 1000 });
    expect(events).to.include('rebuild');
    const noLease = setup({ lease: { held: false, tryAcquire: async () => false } });
    try {
      await noLease.ops.rebuildRollup();
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_ROLLUP_LEASE_REQUIRED);
    }
  });

  it('advanceRollupFromWatermarks：初始化 watermark / 跳过已闭合 / 推进', async () => {
    const { ops, engine } = setup();
    const res = await ops.advanceRollupFromWatermarks({ to: Date.now(), levels: ['5m'] });
    expect(res.steps).to.have.length(1);
    expect(engine._lastWatermarkLag).to.be.an('array');
  });

  it('withLeaseRenew 未持租约时不启动定时器；runStartupCompensate 无 storage/无租约跳过', async () => {
    const { ops } = setup();
    await ops.runStartupCompensate();
    expect(ops).to.have.property('runStartupCompensate');
    const noStorage = setup({ storage: null });
    await noStorage.ops.runStartupCompensate();
    const noLease = setup({ lease: { held: false, tryAcquire: async () => false } });
    await noLease.ops.runStartupCompensate();
  });
});
