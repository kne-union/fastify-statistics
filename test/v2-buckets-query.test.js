const { expect } = require('chai');
const { QueryEngine } = require('../libs/engine/query');
const { Registry } = require('../libs/engine/registry');
const { Aggregator } = require('../libs/engine/aggregator');
const { TimeWheel } = require('../libs/engine/time-wheel');
const { codes } = require('../libs/engine/errors');

const MINUTE = 60 * 1000;
const HOUR = 60 * MINUTE;
const BASE = Math.floor(Date.UTC(2026, 0, 15, 10, 0, 0) / HOUR) * HOUR;
const FROZEN_NOW = BASE + 30 * MINUTE;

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
  const query = new QueryEngine({ registry, aggregator: agg, timeWheel, storage, providerGate: null, stats: null });
  return { registry, timeWheel, agg, query };
}

describe('v2 buckets query: query.buckets', () => {
  let origNow;
  before(() => {
    origNow = Date.now;
    Date.now = () => FROZEN_NOW;
  });
  after(() => {
    Date.now = origNow;
  });

  it('校验：gauge / 非法 level / 非法范围提前失败', async () => {
    const storage = makeStorage();
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['x'] });
    registry.register({ name: 'g', kind: 'gauge', labelNames: [] });

    const expectCode = async (promise, code) => {
      try {
        await promise;
        throw new Error('should fail');
      } catch (err) {
        expect(err.code).to.equal(code);
      }
    };
    await expectCode(query.buckets({ metric: 'g', from: BASE - HOUR, to: BASE }), codes.E_KIND_MISMATCH);
    await expectCode(query.buckets({ metric: 'c', from: BASE - HOUR, to: BASE, level: 'bogus' }), codes.E_INVALID_QUERY);
    await expectCode(query.buckets({ metric: 'c', from: BASE, to: BASE - 1 }), codes.E_QUERY_RANGE_TOO_LARGE);
    expect(storage.calls).to.have.length(0);
  });

  it('一次读回全部 1h 桶（逐级读取），按 windowStart 排序，每桶独立 sum/count', async () => {
    const rows = [
      { seriesKey: 'c|x=1', windowStart: BASE - HOUR, sum: 3, count: 3 },
      { seriesKey: 'c|x=1', windowStart: BASE, sum: 5, count: 5 },
      { seriesKey: 'c|x=1', windowStart: BASE + HOUR, sum: 7, count: 7 }
    ];
    const storage = makeStorage({ '1h': rows });
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['x'] });
    registry.ensureSeries('c', { x: '1' });

    const out = await query.buckets({ metric: 'c', from: BASE - HOUR, to: BASE + 2 * HOUR, level: '1h' });

    expect(storage.calls.length).to.be.greaterThan(0);
    expect(storage.calls.every(c => c.level === '1m' || c.level === '5m' || c.level === '1h')).to.equal(true);
    expect(out.map(b => b.windowStart)).to.deep.equal([BASE - HOUR, BASE, BASE + HOUR]);
    expect(out.map(b => b.data)).to.deep.equal([3, 5, 7]);
    expect(out.map(b => b._count)).to.deep.equal([3, 5, 7]);
  });

  it('groupBy 按 label 分组，桶内返回 keyed object', async () => {
    const rows = [
      { seriesKey: 'c|status=ok|type=a', windowStart: BASE, sum: 2, count: 2 },
      { seriesKey: 'c|status=ok|type=b', windowStart: BASE, sum: 4, count: 4 }
    ];
    const storage = makeStorage({ '1h': rows });
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['type', 'status'] });
    registry.ensureSeries('c', { type: 'a', status: 'ok' });
    registry.ensureSeries('c', { type: 'b', status: 'ok' });

    const out = await query.buckets({ metric: 'c', from: BASE, to: BASE + HOUR, level: '1h', groupBy: ['type', 'status'] });

    expect(out).to.have.length(1);
    expect(out[0].data).to.deep.equal({ 'a|ok': 2, 'b|ok': 4 });
  });

  it('粗桶覆盖的细粒度内存窗口不重复计（跨级去重）', async () => {
    // 1h 桶在 BASE，sum=10；内存里有落在 BASE 这一小时内的多个 1m 窗口，
    // 它们已被 1h 粗桶覆盖，不应再加一遍。
    const rows = [{ seriesKey: 'c|x=1', windowStart: BASE, sum: 10, count: 10 }];
    const storage = makeStorage({ '1h': rows });
    const { registry, agg, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['x'] });
    const series = registry.ensureSeries('c', { x: '1' });
    agg.record(series.id, 3, BASE + 10 * MINUTE);
    agg.record(series.id, 4, BASE + 20 * MINUTE);

    const out = await query.buckets({ metric: 'c', from: BASE, to: BASE + HOUR, level: '1h' });
    expect(out).to.have.length(1);
    expect(out[0].data).to.equal(10);
  });

  it('无匹配 series 时返回空数组且不读存储', async () => {
    const storage = makeStorage();
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['x'] });
    const out = await query.buckets({ metric: 'c', from: BASE, to: BASE + HOUR, level: '1h', labels: { x: 'missing' } });
    expect(out).to.deep.equal([]);
    expect(storage.calls).to.have.length(0);
  });

  it('未指定 level 时按范围选择级别，逐级读取到该级别为止', async () => {
    const rows = [{ seriesKey: 'c|x=1', windowStart: BASE, sum: 1, count: 1 }];
    const storage = makeStorage({ '1d': rows });
    const { registry, query } = setup({ storage });
    registry.register({ name: 'c', kind: 'counter', labelNames: ['x'] });
    registry.ensureSeries('c', { x: '1' });
    await query.buckets({ metric: 'c', from: BASE, to: BASE + 30 * 24 * HOUR });
    const levels = storage.calls.map(c => c.level);
    expect(levels).to.include('1d');
    expect(levels.every(l => ['1m', '5m', '1h', '1d'].includes(l))).to.equal(true);
    expect(levels.every(l => !['1w', '1mo'].includes(l))).to.equal(true);
  });
});
