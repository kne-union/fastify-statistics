const { expect } = require('chai');
const { QueryEngine } = require('../libs/engine/query');
const { Registry } = require('../libs/engine/registry');
const { Aggregator } = require('../libs/engine/aggregator');
const { TimeWheel } = require('../libs/engine/time-wheel');
const { codes } = require('../libs/engine/errors');

const MINUTE = 60 * 1000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
// 冻结时钟：落在 1m 窗口中间，屏蔽真实时间抖动
const BASE = Math.floor(Date.UTC(2026, 0, 15, 10, 0, 30) / MINUTE) * MINUTE;
const FROZEN_NOW = BASE + 30000;

function makeStorage(levelRows = {}) {
  const calls = [];
  return {
    calls,
    async queryWindows(args) {
      calls.push(args);
      const keys = new Set(args.seriesKeys || []);
      const rows = levelRows[args.level] || [];
      return rows.filter(row => row.windowStart >= args.from && row.windowStart < args.to && (keys.size === 0 || keys.has(row.seriesKey)));
    },
    mergeRows(rows) {
      return rows.map(row => ({
        seriesKey: row.seriesKey,
        windowStart: +new Date(row.windowStart),
        sum: row.sum,
        count: row.count,
        completeness: row.completeness || 'complete',
        sketch: row.sketch || null
      }));
    }
  };
}

function setup({ storage = null } = {}) {
  const registry = new Registry();
  const timeWheel = new TimeWheel();
  const agg = new Aggregator({ registry, timeWheel });
  const query = new QueryEngine({
    registry,
    aggregator: agg,
    timeWheel,
    storage,
    providerGate: null,
    stats: null
  });
  return { registry, timeWheel, agg, query };
}

describe('v2 batch query: query.batch', () => {
  let origNow;
  before(() => {
    origNow = Date.now;
    Date.now = () => FROZEN_NOW;
  });
  after(() => {
    Date.now = origNow;
  });

  it('参数校验：非数组 / 非法项 / 未知类型 / kind 与范围错误提前失败（不触发存储）', async () => {
    const storage = makeStorage();
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['x'] });
    registry.register({ name: 'h', kind: 'histogram', labelNames: [] });
    registry.register({ name: 'g', kind: 'gauge', labelNames: [] });

    expect(await query.batch([])).to.deep.equal([]);

    const expectCode = async (promise, code) => {
      try {
        await promise;
        throw new Error('should fail');
      } catch (err) {
        expect(err.code).to.equal(code);
      }
    };

    await expectCode(query.batch('bad'), codes.E_INVALID_QUERY);
    await expectCode(query.batch({ metric: 'c' }), codes.E_INVALID_QUERY);
    await expectCode(query.batch([null]), codes.E_INVALID_QUERY);
    await expectCode(query.batch([[1]]), codes.E_INVALID_QUERY);
    await expectCode(query.batch([{ type: 'bogus', metric: 'c' }]), codes.E_INVALID_QUERY);
    await expectCode(query.batch([{ type: 'total', metric: 'missing', from: BASE - MINUTE, to: BASE }]), codes.E_UNREGISTERED_METRIC);
    await expectCode(query.batch([{ type: 'total', metric: 'g', from: BASE - MINUTE, to: BASE }]), codes.E_KIND_MISMATCH);
    await expectCode(query.batch([{ type: 'rate', metric: 'g' }]), codes.E_KIND_MISMATCH);
    await expectCode(query.batch([{ type: 'quantile', metric: 'c' }]), codes.E_KIND_MISMATCH);
    await expectCode(query.batch([{ type: 'total', metric: 'c', from: BASE, to: BASE - 1 }]), codes.E_QUERY_RANGE_TOO_LARGE);
    await expectCode(query.batch([{ type: 'total', metric: 'c', from: 0, to: 4 * 365 * DAY }]), codes.E_QUERY_RANGE_TOO_LARGE);
    await expectCode(query.batch([{ type: 'current', metric: 'c' }]), codes.E_KIND_MISMATCH);
    await expectCode(query.batch([{ type: 'current', metric: 'g', at: 'bad-at' }]), codes.E_QUERY_RANGE_TOO_LARGE);
    await expectCode(query.batch([{ type: 'derived', metric: 'missing-rule' }]), codes.E_UNREGISTERED_METRIC);

    // fail-fast：前一项合法、后一项非法时，整批失败且不产生任何存储读取
    await expectCode(
      query.batch([
        { type: 'total', metric: 'c', from: BASE - MINUTE, to: BASE },
        { type: 'total', metric: 'g', from: BASE - MINUTE, to: BASE }
      ]),
      codes.E_KIND_MISMATCH
    );
    expect(storage.calls).to.have.length(0);
  });

  it('total 批量：共享 series 匹配、内存快照与同 level 存储读取，结果与单查口径一致', async () => {
    const w0 = BASE - 5 * MINUTE;
    const w1 = BASE - 4 * MINUTE;
    const storage = makeStorage({
      '1m': [
        { seriesKey: 'c1|x=a', windowStart: w0, sum: 5, count: 1 },
        { seriesKey: 'c1|x=a', windowStart: w1, sum: 5, count: 1 },
        { seriesKey: 'c1|x=b', windowStart: w0, sum: 5, count: 1 },
        { seriesKey: 'c1|x=b', windowStart: w1, sum: 5, count: 1 },
        { seriesKey: 'c2|x=a', windowStart: w0, sum: 5, count: 1 },
        { seriesKey: 'c2|x=a', windowStart: w1, sum: 5, count: 1 }
      ]
    });
    const { registry, query, agg } = setup({ storage });
    registry.register({ name: 'c1', kind: 'counter', labelNames: ['x'] });
    registry.register({ name: 'c2', kind: 'counter', labelNames: ['x'] });
    const s1a = registry.registerSeries({ name: 'c1', labels: { x: 'a' } });
    registry.registerSeries({ name: 'c1', labels: { x: 'b' } });
    registry.registerSeries({ name: 'c2', labels: { x: 'a' } });
    agg.applyDelta(s1a.seriesKey, 'counter', FROZEN_NOW, { sumDelta: 2, countDelta: 1 });

    const requests = [
      { type: 'total', metric: 'c1', from: w0, to: BASE + MINUTE, labels: { x: 'a' }, groupBy: ['x'] },
      { type: 'total', metric: 'c1', from: w0, to: BASE + MINUTE },
      { type: 'total', metric: 'c2', from: w0, to: BASE + MINUTE, timezone: 'Asia/Shanghai' }
    ];
    const results = await query.batch(requests);

    // 3 个请求同 level 只发 1 次存储读取：并集 series + 并集区间
    expect(storage.calls).to.have.length(1);
    expect(storage.calls[0].level).to.equal('1m');
    expect(storage.calls[0].from).to.equal(w0);
    expect(storage.calls[0].to).to.equal(BASE + MINUTE);
    expect(storage.calls[0].seriesKeys).to.have.members([s1a.seriesKey, 'c1|x=b', 'c2|x=a']);

    expect(results).to.have.length(3);
    expect(results[0].data).to.deep.equal({ a: 12 });
    expect(results[0]._count).to.equal(3);
    expect(results[1].data).to.equal(22);
    expect(results[1]._count).to.equal(5);
    expect(results[2].data).to.equal(10);
    expect(results[2].timezone).to.equal('Asia/Shanghai');
    expect(results[0].window).to.deep.equal({ start: w0, end: BASE + MINUTE });
    expect(results[0].level).to.equal('1m');
    expect(results[0].completeness).to.equal('complete');
    expect(results[0].incompleteWindows).to.deep.equal([]);
    expect(results[0].unrecoverableWindows).to.deep.equal([]);

    // 与单查结果一致（重置调用计数后逐项查）
    storage.calls.length = 0;
    for (let i = 0; i < requests.length; i += 1) {
      const single = await query.total(requests[i]);
      expect(results[i]).to.deep.equal(single);
    }
    expect(storage.calls).to.have.length(3);
  });

  it('不同 level 按组共享读取，选中级别无行时回退（跨级别回退与全空回退）', async () => {
    const dayStart = Date.UTC(2026, 0, 15, 0, 0, 0);
    const storage = makeStorage({
      '1m': [{ seriesKey: 'c', windowStart: BASE - 10 * MINUTE, sum: 3, count: 1 }],
      '1h': [{ seriesKey: 'c', windowStart: BASE - 2 * DAY, sum: 7, count: 1 }],
      '1d': [{ seriesKey: 'd', windowStart: dayStart, sum: 11, count: 1 }]
    });
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: [] });
    registry.register({ name: 'd', kind: 'counter', labelNames: [] });
    registry.register({ name: 'e', kind: 'counter', labelNames: [] });
    registry.registerSeries({ name: 'c', labels: {} });
    registry.registerSeries({ name: 'd', labels: {} });
    registry.registerSeries({ name: 'e', labels: {} });

    const results = await query.batch([
      // 1h span -> 1m level
      { type: 'total', metric: 'c', from: BASE - 30 * MINUTE, to: BASE + 30 * MINUTE },
      // 5d span -> 1h level
      { type: 'total', metric: 'c', from: BASE - 5 * DAY, to: BASE },
      // 1d span -> 5m level，无 5m 行，回退到 1d
      { type: 'total', metric: 'd', from: BASE - DAY, to: BASE },
      // 1d span -> 5m level，所有级别均无行
      { type: 'total', metric: 'e', from: BASE - DAY, to: BASE }
    ]);

    expect(results[0].data).to.equal(3);
    expect(results[0].level).to.equal('1m');
    expect(results[1].data).to.equal(7);
    expect(results[1].level).to.equal('1h');
    expect(results[2].data).to.equal(11);
    expect(results[2].level).to.equal('1d');
    expect(results[3].data).to.equal(0);
    expect(results[3].level).to.equal('5m');

    // 组内共享：1m、1h、5m 各一次；d/e 的跨级回退也批量合并——
    // 每个候选 level 只读一次（1m → 1h → 1d → 1w → 1mo），d 在 1d 命中后退出，e 走完全部级别。
    expect(storage.calls.map(call => call.level)).to.deep.equal(['1m', '1h', '5m', '1m', '1h', '1d', '1w', '1mo']);
  });

  it('跨级回退不随窗口数放大：100 个 1h 窗口（数据落 1h）只做常数次存储读取', async () => {
    const storage = makeStorage({
      '1h': Array.from({ length: 100 }, (_, i) => ({
        seriesKey: 'c',
        windowStart: BASE - 100 * HOUR + i * HOUR,
        sum: 1,
        count: 1
      }))
    });
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: [] });
    registry.registerSeries({ name: 'c', labels: {} });

    // 100 个 1h 窗口，pickLevelForRange 选 1m，但数据落在 1h —— 触发跨级回退
    const requests = Array.from({ length: 100 }, (_, i) => ({
      type: 'total',
      metric: 'c',
      from: BASE - 100 * HOUR + i * HOUR,
      to: BASE - 100 * HOUR + (i + 1) * HOUR
    }));
    const results = await query.batch(requests);

    expect(results).to.have.length(100);
    expect(results.every(r => r.data === 1 && r.level === '1h')).to.equal(true);
    // 回退前：1m 主查询 1 次 + 100 plan × 逐级别回退 = 201 次；
    // 回退批量化后：1m 主查询 + 每个候选 level 最多 1 次 = 有上界，与窗口数无关。
    expect(storage.calls.length).to.be.at.most(6);
  });

  it('无匹配 series 时不查询存储：无 groupBy 返回 0，groupBy 返回空对象', async () => {
    const storage = makeStorage();
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['x'] });
    const [plain, grouped] = await query.batch([
      { type: 'total', metric: 'c', from: BASE - MINUTE, to: BASE },
      { type: 'total', metric: 'c', from: BASE - MINUTE, to: BASE, groupBy: ['x'] }
    ]);
    expect(storage.calls).to.have.length(0);
    expect(plain.data).to.equal(0);
    expect(grouped.data).to.deep.equal({});
  });

  it('混合 total / rate / quantile / current / derived：按请求顺序返回，缺省 type 与默认窗口生效', async () => {
    const { registry, query, agg } = setup();
    registry.register({ name: 'c', kind: 'counter', labelNames: ['route'] });
    registry.register({ name: 'h', kind: 'histogram', labelNames: [] });
    registry.register({
      name: 'g',
      kind: 'gauge',
      labelNames: [],
      provider: async () => ({ snapshotAt: FROZEN_NOW, values: [{ labels: {}, value: 9 }] })
    });
    registry.registerRule('ratio', {
      op: 'div',
      args: [
        { op: 'rate', metric: 'c', window: '5m' },
        { op: 'rate', metric: 'c', window: '5m' }
      ]
    });
    const cs = registry.registerSeries({ name: 'c', labels: { route: '/a' } });
    const hs = registry.registerSeries({ name: 'h', labels: {} });
    agg.applyDelta(cs.seriesKey, 'counter', FROZEN_NOW, { sumDelta: 10, countDelta: 1 });
    agg.observe(hs.id, 10, FROZEN_NOW);
    agg.observe(hs.id, 20, FROZEN_NOW);

    const results = await query.batch([
      { type: 'rate', metric: 'c', groupBy: ['route'] },
      { type: 'quantile', metric: 'h', q: 0.5 },
      { type: 'current', metric: 'g' },
      { type: 'derived', metric: 'ratio', from: BASE - MINUTE, to: BASE + MINUTE },
      { metric: 'c', from: BASE - MINUTE, to: BASE + MINUTE }
    ]);

    expect(results).to.have.length(5);
    const singleRate = await query.rate({ metric: 'c', window: '5m', groupBy: ['route'] });
    const singleQuantile = await query.quantile({ metric: 'h', q: 0.5, window: '1h' });
    expect(results[0]).to.deep.equal(singleRate);
    expect(results[1]).to.deep.equal(singleQuantile);
    expect(results[2].data).to.equal(9);
    expect(results[2].stale).to.equal(false);
    expect(results[2].snapshotAt).to.equal(FROZEN_NOW);
    expect(results[3].data).to.be.closeTo(1, 1e-9);
    expect(results[4].data).to.equal(10);
    expect(results[4].timezone).to.equal(null);
  });

  it('completeness 按请求独立透传，不相互污染', async () => {
    const w0 = BASE - 3 * MINUTE;
    const w1 = BASE - 2 * MINUTE;
    const storage = makeStorage({
      '1m': [
        { seriesKey: 'c', windowStart: w0, sum: 4, count: 1, completeness: 'incomplete' },
        { seriesKey: 'c', windowStart: w1, sum: 6, count: 1, completeness: 'complete' }
      ]
    });
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: [] });
    registry.registerSeries({ name: 'c', labels: {} });
    const [incomplete, complete] = await query.batch([
      { type: 'total', metric: 'c', from: w0, to: w0 + MINUTE },
      { type: 'total', metric: 'c', from: w1, to: w1 + MINUTE }
    ]);
    expect(incomplete.data).to.equal(0);
    expect(incomplete.completeness).to.equal('incomplete');
    expect(incomplete.incompleteWindows).to.deep.equal([`c|${w0}`]);
    expect(complete.data).to.equal(6);
    expect(complete.completeness).to.equal('complete');
    expect(complete.incompleteWindows).to.deep.equal([]);
  });
});
