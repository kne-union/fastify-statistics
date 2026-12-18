const { expect } = require('chai');
const { QueryEngine } = require('../libs/engine/query');
const { Registry } = require('../libs/engine/registry');
const { Aggregator } = require('../libs/engine/aggregator');
const { TimeWheel } = require('../libs/engine/time-wheel');
const { codes } = require('../libs/engine/errors');

function setup(opts = {}) {
  const registry = new Registry();
  const timeWheel = new TimeWheel();
  const agg = new Aggregator({ registry, timeWheel });
  const stats = { events: [], inc(k, v) { this.events.push(k); } };
  const query = new QueryEngine({
    registry,
    aggregator: agg,
    timeWheel,
    storage: opts.storage || null,
    providerGate: opts.providerGate || null,
    stats
  });
  return { registry, timeWheel, agg, query, stats };
}

describe('coverage: query 专项分支', function () {
  this.timeout(10000);

  it('current 拒绝非 gauge / 无 series 返回 stale', async () => {
    const { registry, query } = setup();
    registry.register({ name: 'c', kind: 'counter', labelNames: [] });
    try {
      await query.current({ metric: 'c' });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_KIND_MISMATCH);
    }
    registry.register({ name: 'g', kind: 'gauge', labelNames: [] });
    const res = await query.current({ metric: 'g' });
    expect(res.data).to.equal(null);
    expect(res.stale).to.equal(true);
  });

  it('current provider 非法结果被吞掉并计入失败', async () => {
    const { registry, query, stats } = setup();
    registry.register({
      name: 'g',
      kind: 'gauge',
      labelNames: [],
      staleness: '1ms',
      provider: async () => ({ snapshotAt: 'not-a-number', values: 'bad' })
    });
    const res = await query.current({ metric: 'g' });
    expect(res.stale).to.equal(true);
    expect(stats.events).to.include('gauge_provider_refresh_failures_total');
  });

  it('current provider values 元素非法被拒绝', async () => {
    const { registry, query } = setup();
    registry.register({
      name: 'g2',
      kind: 'gauge',
      labelNames: ['x'],
      staleness: '1ms',
      provider: async () => ({ snapshotAt: Date.now(), values: [{ labels: 'bad', value: 1 }] })
    });
    const res = await query.current({ metric: 'g2' });
    expect(res.data).to.equal(null);
  });

  it('current 多维 provider 成功返回对象并共享 snapshotAt', async () => {
    const { registry, query } = setup();
    const now = Date.now();
    registry.register({
      name: 'multi',
      kind: 'gauge',
      labelNames: ['x'],
      staleness: '5m',
      provider: async () => ({
        snapshotAt: now,
        values: [
          { labels: { x: 'a' }, value: 3 },
          { labels: { x: 'b' }, value: 5 }
        ]
      })
    });
    const res = await query.current({ metric: 'multi' });
    expect(res.data).to.be.an('object');
    expect(res.snapshotAt).to.equal(now);
    expect(Object.values(res.data)).to.have.members([3, 5]);
  });

  it('current 从 storage 读取 gauge 行', async () => {
    const storage = {
      getGauge: async () => ({ value: 42, ts: new Date(Date.now()).toISOString() })
    };
    const { registry, query } = setup({ storage });
    registry.register({ name: 'gs', kind: 'gauge', labelNames: [], staleness: '5m' });
    registry.registerSeries({ name: 'gs', labels: {} });
    const res = await query.current({ metric: 'gs' });
    expect(res.data).to.equal(42);
  });

  it('no providerGate 时的 200ms 超时路径（慢 provider）', async () => {
    const { registry, query } = setup();
    registry.register({
      name: 'slow',
      kind: 'gauge',
      labelNames: [],
      staleness: '1ms',
      provider: async ({ signal }) =>
        new Promise(resolve => {
          signal.addEventListener('abort', () => resolve({ snapshotAt: Date.now(), values: [{ labels: {}, value: 1 }] }));
        })
    });
    const res = await query.current({ metric: 'slow' });
    expect(res).to.have.property('data');
  });

  it('total 拒绝非法区间与超大区间、拒绝 gauge', async () => {
    const { registry, query } = setup();
    registry.register({ name: 'c', kind: 'counter', labelNames: [] });
    try {
      await query.total({ metric: 'c', from: 200, to: 100 });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_QUERY_RANGE_TOO_LARGE);
    }
    try {
      await query.total({ metric: 'c', from: 0, to: 10 * 365 * 24 * 3600 * 1000 });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_QUERY_RANGE_TOO_LARGE);
    }
    registry.register({ name: 'g', kind: 'gauge', labelNames: [] });
    try {
      await query.total({ metric: 'g', from: 0, to: Date.now() });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_KIND_MISMATCH);
    }
  });

  it('rate groupBy 与 quantile 拒绝非 histogram', async () => {
    const { registry, agg, query, timeWheel } = setup();
    registry.register({ name: 'c', kind: 'counter', labelNames: ['route'] });
    const s1 = registry.registerSeries({ name: 'c', labels: { route: '/a' } });
    const now = Date.now();
    agg.applyDelta(s1.seriesKey, 'counter', now, { sumDelta: 10, countDelta: 1 });
    const rateGrouped = await query.rate({ metric: 'c', window: '5m', groupBy: ['route'] });
    expect(rateGrouped.data).to.have.property('/a');

    registry.register({ name: 'g', kind: 'gauge', labelNames: [] });
    try {
      await query.rate({ metric: 'g' });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_KIND_MISMATCH);
    }
    try {
      await query.quantile({ metric: 'c' });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_KIND_MISMATCH);
    }
    expect(timeWheel).to.exist;
  });

  it('current: providerGate 抛错时保留 stale（有 gate 分支）', async () => {
    const { registry, query } = setup({
      providerGate: { run: async () => { throw new Error('gate down'); } }
    });
    registry.register({
      name: 'gg',
      kind: 'gauge',
      labelNames: [],
      staleness: '1ms',
      provider: async () => ({ snapshotAt: Date.now(), values: [{ labels: {}, value: 1 }] })
    });
    const res = await query.current({ metric: 'gg' });
    expect(res.stale).to.equal(true);
  });

  it('derived 规则不存在抛错', async () => {
    const { query } = setup();
    try {
      await query.derived({ metric: 'missing' });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_UNREGISTERED_METRIC);
    }
  });
});
