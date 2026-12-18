const { expect } = require('chai');
const {
  normalizeLabels,
  formatLabels,
  buildSeriesKey,
  parseDurationMs,
  LEVEL_MS,
  truncateWindowStart,
  nextWindowStart,
  pickLevelForRange
} = require('../libs/engine/series-key');
const { TimeWheel } = require('../libs/engine/time-wheel');
const { RingBuffer } = require('../libs/engine/ring-buffer');
const { Registry } = require('../libs/engine/registry');
const { Aggregator } = require('../libs/engine/aggregator');
const { Coordinator } = require('../libs/engine/coordinator');
const { TenantGuard } = require('../libs/engine/tenant');
const { SimpleSketch } = require('../libs/engine/sketch');
const { codes } = require('../libs/engine/errors');

describe('coverage: series-key 全部分支', () => {
  it('normalizeLabels 过滤 null/undefined/空串并按键排序', () => {
    expect(normalizeLabels({ b: '2', a: null, c: '', d: 3, e: undefined, f: 0 })).to.deep.equal({
      b: '2',
      d: '3',
      f: '0'
    });
    expect(normalizeLabels()).to.deep.equal({});
  });

  it('formatLabels / buildSeriesKey 空与非空', () => {
    expect(formatLabels({ a: '1', b: '2' })).to.equal('a=1|b=2');
    expect(buildSeriesKey('m', {})).to.equal('m');
    expect(buildSeriesKey('m', { a: '1' })).to.equal('m|a=1');
  });

  it('parseDurationMs 各时间单位与 fallback', () => {
    expect(parseDurationMs(null, 99)).to.equal(99);
    expect(parseDurationMs(123, 0)).to.equal(123);
    expect(parseDurationMs('10ms')).to.equal(10);
    expect(parseDurationMs('5s')).to.equal(5000);
    expect(parseDurationMs('3m')).to.equal(180000);
    expect(parseDurationMs('2h')).to.equal(7200000);
    expect(parseDurationMs('1d')).to.equal(86400000);
    expect(parseDurationMs('bogus', 7)).to.equal(7);
  });

  it('truncateWindowStart 覆盖 1m/1d/1w/1mo 与非法 level', () => {
    const t = Date.UTC(2026, 0, 15, 10, 37, 22); // 周四
    expect(truncateWindowStart(t, '1m')).to.equal(Date.UTC(2026, 0, 15, 10, 37));
    expect(truncateWindowStart(t, '1d')).to.equal(Date.UTC(2026, 0, 15));
    expect(truncateWindowStart(t, '1w')).to.equal(Date.UTC(2026, 0, 12)); // 周一
    expect(truncateWindowStart(t, '1mo')).to.equal(Date.UTC(2026, 0, 1));
    expect(() => truncateWindowStart(t, 'bad')).to.throw('Unknown level');
  });

  it('nextWindowStart 覆盖 1mo 与普通级别', () => {
    expect(nextWindowStart(Date.UTC(2026, 0, 1), '1mo')).to.equal(Date.UTC(2026, 1, 1));
    expect(nextWindowStart(1000, '1m')).to.equal(1000 + LEVEL_MS['1m']);
  });

  it('pickLevelForRange 覆盖全部档位边界', () => {
    const D = LEVEL_MS['1d'];
    expect(pickLevelForRange(0, 2 * LEVEL_MS['1h'])).to.equal('1m');
    expect(pickLevelForRange(0, LEVEL_MS['1d'])).to.equal('5m');
    expect(pickLevelForRange(0, 7 * D)).to.equal('1h');
    expect(pickLevelForRange(0, 90 * D)).to.equal('1d');
    expect(pickLevelForRange(0, 400 * D)).to.equal('1w');
    expect(pickLevelForRange(0, 800 * D)).to.equal('1mo');
  });
});

describe('coverage: time-wheel 全部分支', () => {
  it('windowEnd 与未来事件被拒绝', () => {
    const tw = new TimeWheel();
    const now = Date.now();
    const ws = tw.windowStart(now);
    expect(tw.windowEnd(ws)).to.equal(ws + LEVEL_MS['1m']);
    const future = tw.assign(now + 10 * 60 * 1000, now); // 超过 now + lateMs(5m)
    expect(future.accepted).to.equal(false);
    expect(future.late).to.equal(true);
    expect(tw.lateEvents).to.equal(1);
  });
});

describe('coverage: ring-buffer 全部分支', () => {
  it('compact / drop-oldest / critical 背压 / 高水位采样丢弃', () => {
    const rb = new RingBuffer({ capacityBytes: 192 * 2, maxItems: 2, highWatermark: 1 });
    expect(rb.drain()).to.deep.equal([]); // 空 drain

    // 满时 critical 项挤掉最旧项（触发 _dropOldest + compact）
    rb.push({ seriesKey: 'a', ts: 1, critical: true });
    rb.push({ seriesKey: 'b', ts: 2, critical: true });
    const ok = rb.push({ seriesKey: 'c', ts: 3, critical: true });
    expect(ok).to.equal(true);
    expect(rb.dropped).to.equal(1);
    expect(rb.takeDroppedWindows()).to.include('a|1');

    // drain 后 head 小 → compactIfNeeded 提前返回；再 drain 触发 compact
    const rb2 = new RingBuffer({ capacityBytes: 192 * 10, maxItems: 5, highWatermark: 1 });
    for (let i = 0; i < 5; i++) rb2.push({ seriesKey: 'x', ts: i });
    rb2.drain(1); // head=1, 1<1024 且 2<5 → 早退
    expect(rb2.drain(4)).to.have.length(4); // head=5 → compact

    // 高水位 + 随机采样丢弃
    const origRandom = Math.random;
    Math.random = () => 0;
    try {
      const rb3 = new RingBuffer({ highWatermark: 0 });
      const pushed = rb3.push({ seriesKey: 'y', ts: 9 });
      expect(pushed).to.equal(false);
      expect(rb3.takeDroppedWindows()).to.include('y|9');
    } finally {
      Math.random = origRandom;
    }
  });
});

describe('coverage: registry 校验与自动注册分支', () => {
  function fresh(options) {
    return new Registry(options);
  }

  it('register 参数/provider/kind 校验', () => {
    const r = fresh();
    expect(() => r.register({ kind: 'counter' })).to.throw().with.property('code', codes.E_UNREGISTERED_METRIC);
    expect(() => r.register({ name: 'x', kind: 'weird' })).to.throw().with.property('code', codes.E_KIND_MISMATCH);
    expect(() =>
      r.register({ name: 'p', kind: 'counter', provider: async () => ({}) })
    ).to.throw().with.property('code', codes.E_PROVIDER_INVALID);
    expect(() => r.register({ name: 'g', kind: 'gauge', provider: () => ({}) })).to.throw().with.property(
      'code',
      codes.E_PROVIDER_INVALID
    );
  });

  it('getMetric 未注册抛错 / hasMetric', () => {
    const r = fresh();
    expect(r.hasMetric('nope')).to.equal(false);
    expect(() => r.getMetric('nope')).to.throw().with.property('code', codes.E_UNREGISTERED_METRIC);
  });

  it('validateLabels 跳过 overflow 标签并拒绝非法标签', () => {
    const r = fresh();
    const m = r.register({ name: 'm', kind: 'counter', labelNames: ['a'] });
    expect(r.validateLabels(m, { __overflow__: '1', a: '2' })).to.deep.equal({ __overflow__: '1', a: '2' });
    expect(() => r.validateLabels(m, { b: 'x' })).to.throw().with.property('code', codes.E_LABEL_NOT_ALLOWED);
  });

  it('ensureSeries autoRegister 与 validateDerives 缺规则', () => {
    const r = fresh({ autoRegister: true });
    const s = r.ensureSeries('auto', { a: '1' });
    expect(s.name).to.equal('auto');
    expect(r.hasMetric('auto')).to.equal(true);

    const r2 = fresh();
    r2.register({ name: 'd', kind: 'counter', derives: ['missing_rule'] });
    expect(() => r2.validateDerives()).to.throw().with.property('code', codes.E_UNREGISTERED_METRIC);
  });

  it('规则注册与读取', () => {
    const r = fresh();
    expect(r.getRule('none')).to.equal(null);
    r.registerRule('rate', { op: 'div', args: [] });
    expect(r.getRule('rate')).to.deep.equal({ op: 'div', args: [] });
  });
});

describe('coverage: tenant 配额分支', () => {
  it('namespace metric 配额', () => {
    const guard = new TenantGuard({ multiTenant: true, maxMetricsPerNamespace: 1 });
    const r = new Registry({ tenantGuard: guard });
    r.register({ name: 'm1', kind: 'counter', namespace: 'ns' });
    expect(() => r.register({ name: 'm2', kind: 'counter', namespace: 'ns' })).to.throw().with.property(
      'code',
      codes.E_CARDINALITY_LIMIT
    );
  });

  it('namespace series 配额', () => {
    const guard = new TenantGuard({ multiTenant: true, maxSeriesPerNamespace: 1 });
    const r = new Registry({ tenantGuard: guard });
    r.register({ name: 's', kind: 'counter', labelNames: ['a'], namespace: 'ns' });
    r.registerSeries({ name: 's', labels: { a: '1' } });
    expect(() => r.registerSeries({ name: 's', labels: { a: '2' } })).to.throw().with.property(
      'code',
      codes.E_CARDINALITY_LIMIT
    );
  });
});

describe('coverage: coordinator 全部分支', () => {
  it('空环 owner、重复 addNode、removeNode、isOwner 与 wrap-around', () => {
    const c = new Coordinator({ virtualNodes: 16 });
    expect(c.owner('k')).to.equal(null);
    c.addNode('n1');
    c.addNode('n1'); // 重复节点直接返回
    c.addNode('n2');
    const owner = c.owner('k');
    expect(c.isOwner(owner, 'k')).to.equal(true);
    expect(c.isOwner(owner === 'n1' ? 'n2' : 'n1', 'k')).to.equal(false);
    c.removeNode('n2');
    c.removeNode('n1');
    expect(c.owner('k')).to.equal(null);

    // 强制 hash 超过环上所有点 → wrap 到第一个节点
    const c2 = new Coordinator();
    c2.addNode('only');
    c2._hash = () => 0xffffffff;
    expect(c2.owner('any')).to.equal('only');
  });
});

describe('coverage: aggregator 全部分支', () => {
  function makeAgg() {
    const registry = new Registry();
    const timeWheel = new TimeWheel();
    const deltas = [];
    const agg = new Aggregator({ registry, timeWheel, onDelta: d => deltas.push(d) });
    return { registry, timeWheel, agg, deltas };
  }
  function reg(registry, name, kind, opts = {}) {
    registry.register({ name, kind, labelNames: [], ...opts });
    return registry.registerSeries({ name, labels: {} });
  }

  it('emptySlot(gauge) / getSlot / snapshotWindow 无槽与 gauge 返回 null', () => {
    const { registry, agg, timeWheel } = makeAgg();
    const g = reg(registry, 'g', 'gauge');
    const ws = timeWheel.windowStart(Date.now());
    const slot = agg.getSlot(g.id, ws); // emptySlot gauge 分支
    expect(slot.kind).to.equal('gauge');
    expect(slot.last).to.equal(null);
    expect(agg.snapshotWindow(g.id, ws)).to.equal(null); // gauge slot → null
    expect(agg.snapshotWindow(g.id, ws + 1)).to.equal(null); // 无槽 → null
  });

  it('record deprecated / 非有限值；observe kind/负值；set kind/非有限值', () => {
    const { registry, agg } = makeAgg();
    const dep = reg(registry, 'dep', 'counter', { deprecated: true });
    expect(() => agg.record(dep.id, 1)).to.throw().with.property('code', codes.E_UNREGISTERED_SERIES);

    const c = reg(registry, 'c', 'counter');
    expect(agg.record(c.id, 'NaN')).to.equal(undefined);
    const h = reg(registry, 'h', 'histogram');
    expect(() => agg.record(h.id, 1)).to.throw().with.property('code', codes.E_KIND_MISMATCH);
    expect(agg.observe(h.id, -1)).to.equal(undefined);
    expect(agg.observe(h.id, 'NaN')).to.equal(undefined);
    expect(() => agg.observe(c.id, 1)).to.throw().with.property('code', codes.E_KIND_MISMATCH);
    const g = reg(registry, 'g', 'gauge');
    expect(() => agg.set(c.id, 1)).to.throw().with.property('code', codes.E_KIND_MISMATCH);
    expect(agg.set(g.id, 'NaN')).to.equal(undefined);
  });

  it('applyDelta: 未注册 series 忽略；gauge；counter 无 sumDelta；histogram 单样本/legacy/mergeDelta', () => {
    const { registry, agg, timeWheel } = makeAgg();
    const ts = Date.now();
    agg.applyDelta('unknown|k', 'counter', ts, { countDelta: 1 }); // 未注册直接返回

    const g = reg(registry, 'g', 'gauge');
    agg.applyDelta(g.seriesKey, 'gauge', ts, { last: 7 });
    expect(agg.getGauge(g.id).last).to.equal(7);

    const c = reg(registry, 'c', 'counter');
    agg.applyDelta(c.seriesKey, 'counter', ts, { countDelta: 3 });
    expect(agg.snapshotWindow(c.id, timeWheel.windowStart(ts)).count).to.equal(3);

    const h = reg(registry, 'h', 'histogram');
    agg.applyDelta(h.seriesKey, 'histogram', ts, { countDelta: 1, sumDelta: 5 }); // legacy 路径
    agg.applyDelta(h.seriesKey, 'histogram', ts, {
      countDelta: 0,
      sumDelta: 0,
      sketchDelta: { gamma: 1.05, n: 1, sum: 5, counts: [[40, 1]] } // mergeDelta 路径
    });
    const hs = agg.snapshotWindow(h.id, timeWheel.windowStart(ts));
    expect(hs.count).to.equal(1);
    expect(hs.sum).to.equal(5);
  });

  it('applyEvent 按 kind 分发，未知 kind 返回 false', () => {
    const { registry, agg } = makeAgg();
    const c = reg(registry, 'c', 'counter');
    const h = reg(registry, 'h', 'histogram');
    const g = reg(registry, 'g', 'gauge');
    expect(agg.applyEvent(c.seriesKey, 'counter', { ts: Date.now(), value: 2 })).to.equal(true);
    expect(agg.applyEvent(h.seriesKey, 'histogram', { ts: Date.now(), value: 3 })).to.equal(true);
    expect(agg.applyEvent(g.seriesKey, 'gauge', { ts: Date.now(), value: 4 })).to.equal(true);
    expect(agg.applyEvent(g.seriesKey, 'unknown', {})).to.equal(false);
  });

  it('markIncomplete/markUnrecoverable/markAllActiveUnrecoverable', () => {
    const { registry, agg, timeWheel } = makeAgg();
    const c = reg(registry, 'c', 'counter');
    const ws = timeWheel.windowStart(Date.now());
    agg.markIncomplete(c.seriesKey, ws);
    expect(agg.getSlot(c.id, ws).incomplete).to.equal(true);
    agg.markUnrecoverable(c.seriesKey, ws);
    expect(agg.getSlot(c.id, ws).unrecoverable).to.equal(true);
    expect(agg.snapshotWindow(c.id, ws).completeness).to.equal('unrecoverable');

    const h = reg(registry, 'h', 'histogram');
    agg.record !== undefined && agg.applyDelta(h.seriesKey, 'counter', ws, { countDelta: 1 });
    agg.markAllActiveUnrecoverable();
    expect(agg.getSlot(h.id, ws).unrecoverable).to.equal(true);
  });

  it('hydrateWindow/hydrateGauge 保护较新内存值', () => {
    const { registry, agg, timeWheel } = makeAgg();
    const c = reg(registry, 'c', 'counter');
    const h = reg(registry, 'h', 'histogram');
    const g = reg(registry, 'g', 'gauge');
    const ws = timeWheel.windowStart(Date.now());

    agg.hydrateWindow('unknown', ws, { count: 1 }); // 无 series
    agg.hydrateWindow(c.seriesKey, ws, null); // 无 snap
    agg.hydrateWindow(g.seriesKey, ws, { count: 1 }); // gauge 跳过
    agg.hydrateWindow(c.seriesKey, ws, { count: 4, sum: 10, min: 1, max: 4 });
    expect(agg.snapshotWindow(c.id, ws).sum).to.equal(10);
    // 内存已有值时不被覆盖
    agg.hydrateWindow(c.seriesKey, ws, { count: 99, sum: 99 });
    expect(agg.snapshotWindow(c.id, ws).sum).to.equal(10);
    // 字符串 sketch 反序列化
    const sketchJson = JSON.stringify(new SimpleSketch().toJSON());
    agg.hydrateWindow(h.seriesKey, ws, { count: 1, sum: 2, sketch: sketchJson });

    agg.hydrateGauge(g.seriesKey, 1, 1000);
    agg.hydrateGauge('unknown', 5, 2000); // 无 series
    agg.hydrateGauge(g.seriesKey, 9, 2000); // 更新
    expect(agg.getGauge(g.id).last).to.equal(9);
    agg.hydrateGauge(g.seriesKey, 3, 500); // 更旧 → 忽略
    expect(agg.getGauge(g.id).last).to.equal(9);
  });

  it('evictBefore 删除旧槽/标记并保留 gauge', () => {
    const { registry, agg, timeWheel } = makeAgg();
    const c = reg(registry, 'c', 'counter');
    const g = reg(registry, 'g', 'gauge');
    const now = Date.now();
    const old = timeWheel.windowStart(now - 10 * 60 * 1000);
    const fresh = timeWheel.windowStart(now);
    agg.applyDelta(c.seriesKey, 'counter', old, { countDelta: 1 });
    agg.applyDelta(c.seriesKey, 'counter', fresh, { countDelta: 1 });
    agg.set(g.id, 1, now);
    agg.markIncomplete(c.seriesKey, old);
    agg.evictBefore(fresh);
    expect(agg.snapshotWindow(c.id, old)).to.equal(null);
    expect(agg.snapshotWindow(c.id, fresh)).to.not.equal(null);
    expect(agg.getGauge(g.id)).to.not.equal(null);
  });
});
