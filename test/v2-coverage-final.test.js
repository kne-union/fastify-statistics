const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');
const { QueryEngine } = require('../libs/engine/query');
const { Registry } = require('../libs/engine/registry');
const { Aggregator } = require('../libs/engine/aggregator');
const { TimeWheel } = require('../libs/engine/time-wheel');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const tmpDir = () => fs.mkdtempSync(path.join(os.tmpdir(), 'stat-cov-final-'));

describe('coverage: worker-bridge 业务分支（集成）', function () {
  this.timeout(15000);

  it('worker 模式 registerSeries/observe/set/replay 双写', async () => {
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      disableWal: true,
      instanceId: 'wb-dual',
      runS4: false,
      flushIntervalMs: 999999
    });
    engine.register({ name: 'wb.h', kind: 'histogram', labelNames: [] });
    engine.register({ name: 'wb.g', kind: 'gauge', labelNames: [] });
    const h = engine.registerSeries({ name: 'wb.h', labels: {} }); // registerSeries 包装
    const g = engine.ensureSeries('wb.g', {});
    await engine.start();
    engine.observe(h.id, 5, Date.now()); // observe 双写
    engine.set(g.id, 9, Date.now()); // set 双写
    await engine.replay(h.id, [{ ts: Date.now(), value: 3 }]); // replay 双写
    await sleep(50);
    expect(engine.aggregator.snapshotWindow(h.id, engine.timeWheel.windowStart(Date.now())).count).to.be.greaterThan(0);
    expect(engine.aggregator.getGauge(g.id).last).to.equal(9);
    await engine.close();
  });

  it('worker 模式 start 前注册 series 也同步（syncExistingState）', async () => {
    const walDir = tmpDir();
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      instanceId: 'wb-sync',
      runS4: false,
      disableWal: false,
      flushIntervalMs: 999999,
      batchMs: 10
    });
    // 在 start（syncExistingState）之前注册
    engine.register({ name: 'wb.pre', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('wb.pre', {});
    await engine.start();
    engine.record(s.id, 7, Date.now());
    await sleep(80);
    const walFile = path.join(walDir, 'wb-sync', 'wal.log');
    expect(fs.existsSync(walFile) && fs.statSync(walFile).size > 0).to.equal(true);
    await engine.close();
  });

  it('worker replay degraded 从 worker 传播到 engine', async () => {
    const walDir = tmpDir();
    const inst = 'wb-degraded';
    const dir = path.join(walDir, inst);
    fs.mkdirSync(dir, { recursive: true });
    // 写入一条损坏 crc 的记录，让 worker replay 进入 degraded
    const body = { v: 2, seq: 1, ts: Date.now(), seriesKey: 'wb.d|', kind: 'counter', payload: { sumDelta: 1, countDelta: 1 } };
    const bad = { ...body, crc32c: 12345 };
    fs.writeFileSync(path.join(dir, 'wal.log'), `${JSON.stringify(bad)}\n`, 'utf8');

    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      instanceId: inst,
      runS4: false,
      disableWal: false,
      flushIntervalMs: 999999,
      batchMs: 10
    });
    engine.register({ name: 'wb.d', kind: 'counter', labelNames: [] });
    engine.ensureSeries('wb.d', {});
    await engine.start();
    expect(engine.degraded).to.equal(true);
    await engine.close();
  });

  it('worker flush 降级：prepareFlush 失败时 origFlush(skipWindows)', async () => {
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      disableWal: true,
      instanceId: 'wb-flush',
      runS4: false,
      flushIntervalMs: 999999
    });
    await engine.start();
    // 终止 worker 使后续 rpc 失败，flush 应降级而非抛错
    await engine._worker.terminate();
    await engine.flushToStorage(); // 不应抛错，走 catch → origFlush(skipWindows)
    expect(true).to.equal(true);
  });
});

describe('coverage: query 业务分支（去重/降级/incomplete）', function () {
  // 冻结时钟：被测 query.js 内部多处读 Date.now()（resultBase.asOf、rate.to、
  // staleness），只固定测试入参没用——那些读取仍会漂移。整 5 分钟边界处
  // recentWs 与粗桶起点对齐会触发跨级去重误判（每 5 分钟偶发失败一次），
  // 因此把时钟本身 mock 成稳定值，测试与被测代码读同一时刻。
  const realDateNow = Date.now;
  const frozenNow = Date.UTC(2026, 5, 15, 10, 1, 0); // 1m 槽严格落在 5m 粗桶内部
  before(function () { Date.now = () => frozenNow; });
  after(function () { Date.now = realDateNow; });

  function setup(storage) {
    const registry = new Registry();
    const tw = new TimeWheel();
    const agg = new Aggregator({ registry, timeWheel: tw });
    const query = new QueryEngine({ registry, aggregator: agg, timeWheel: tw, storage });
    return { registry, tw, agg, query };
  }
  const ws = Date.UTC(2026, 0, 1, 0, 0);

  it('total groupBy 与跨级别 row 去重', async () => {
    const storage = {
      queryWindows: async ({ level }) => (level === '1m' ? [
        { seriesKey: 'c|t=a', windowStart: new Date(ws), sum: 2, count: 1, completeness: 'complete' },
        { seriesKey: 'c|t=b', windowStart: new Date(ws), sum: 3, count: 1, completeness: 'complete' }
      ] : []),
      mergeRows: rows => rows
    };
    const { registry, query } = setup(storage);
    registry.register({ name: 'c', kind: 'counter', labelNames: ['t'] });
    registry.registerSeries({ name: 'c', labels: { t: 'a' } });
    registry.registerSeries({ name: 'c', labels: { t: 'b' } });
    const res = await query.total({ metric: 'c', from: ws, to: ws + 60000, groupBy: ['t'] });
    expect(res.data).to.have.property('a');
    expect(res.data.a).to.equal(2);
    expect(res.data.b).to.equal(3);
  });

  it('incomplete/unrecoverable 行被排除并标记，sketch 实例与字符串都合并', async () => {
    const { SimpleSketch } = require('../libs/engine/sketch');
    const sk = new SimpleSketch();
    sk.add(9);
    const storage = {
      queryWindows: async () => [
        { seriesKey: 'h', windowStart: new Date(ws), sum: 5, count: 1, completeness: 'incomplete' },
        { seriesKey: 'h', windowStart: new Date(ws + 60000), sum: 6, count: 1, completeness: 'unrecoverable' },
        { seriesKey: 'h', windowStart: new Date(ws + 120000), sum: 7, count: 1, completeness: 'complete', sketchBlob: JSON.stringify(sk.toJSON()) }
      ],
      mergeRows: rows => rows
    };
    const { registry, query } = setup(storage);
    registry.register({ name: 'h', kind: 'histogram', labelNames: [] });
    registry.registerSeries({ name: 'h', labels: {} });
    const total = await query.total({ metric: 'h', from: ws, to: ws + 180000 });
    expect(total.data).to.equal(7); // 只有 complete 行计入
    // 含 unrecoverable 窗口时整体完整度必须升级为 unrecoverable（设计 §7.3）
    expect(total.completeness).to.equal('unrecoverable');
    expect(total.incompleteWindows).to.have.length(2);
    expect(total.unrecoverableWindows).to.have.length(1);

    const recentWs = new TimeWheel().windowStart(Date.now());
    storage.queryWindows = async () => [
      { seriesKey: 'h', windowStart: new Date(recentWs), sum: 7, count: 1, completeness: 'complete', sketchBlob: JSON.stringify(sk.toJSON()) }
    ];
    storage.mergeRows = require('../libs/engine/storage').Storage.prototype.mergeRows; // 真实转换 sketchBlob→sketch
    const q = await query.quantile({ metric: 'h', window: '1h' });
    expect(q.data).to.be.greaterThan(0);
  });

  it('内存槽被粗粒度存储行覆盖时跳过（避免重复计数）', async () => {
    // 时钟已在本 describe 的 before 中冻结到 5m 桶内部（offset=1min），
    // 1m 槽严格落在粗桶内，跨级去重不会误判。
    const recentWs = new TimeWheel().windowStart(Date.now());
    const coarseWs = Math.floor(recentWs / (5 * 60000)) * 5 * 60000; // 5m 对齐起点
    const { registry, agg, query, tw } = setup({
      // pickLevelForRange(6m) 选 '1m'，先返回空触发跨级 fallback，再到 '5m' 返回粗桶
      queryWindows: async ({ level }) => (level === '5m' ? [
        { seriesKey: 'c', windowStart: coarseWs, sum: 10, count: 1, completeness: 'complete' }
      ] : []),
      mergeRows: rows => rows
    });
    registry.register({ name: 'c', kind: 'counter', labelNames: [] });
    const s = registry.registerSeries({ name: 'c', labels: {} });
    agg.applyDelta(s.seriesKey, 'counter', recentWs + 1000, { sumDelta: 4, countDelta: 1 }); // 内存 1m 槽落在 5m 粗桶内
    const res = await query.total({ metric: 'c', from: coarseWs, to: coarseWs + 6 * 60000 });
    // 粗桶 [coarseWs, coarseWs+5m) 覆盖内存槽；两者都 Graf 同一数据 → 只算粗桶 10
    expect(res.data).to.equal(10);
    expect(tw.activeLevel).to.equal('1m');
  });

  it('labels 过滤跳过不匹配 series', async () => {
    const { registry, query } = setup(null);
    registry.register({ name: 'c', kind: 'counter', labelNames: ['t'] });
    registry.registerSeries({ name: 'c', labels: { t: 'a' } });
    registry.registerSeries({ name: 'c', labels: { t: 'b' } });
    const res = await query.total({ metric: 'c', labels: { t: 'a' }, from: ws, to: ws + 60000 });
    expect(res.data).to.equal(0); // 无数据的匹配 series
  });
});
