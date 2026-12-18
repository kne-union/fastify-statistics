const { expect } = require('chai');
const { createEngine } = require('../libs/engine/create-engine');
const { codes } = require('../libs/engine/errors');

describe('P0a registry + aggregator + time wheel', () => {
  function setup() {
    const engine = createEngine({
      disableWal: true,
      readyImmediately: true,
      instanceId: 'test-1'
    });
    engine.register({
      name: 'interview.completed',
      kind: 'counter',
      labelNames: ['projectId', 'scene'],
      cardinalityLimit: 3
    });
    engine.register({
      name: 'interview.score',
      kind: 'histogram',
      labelNames: ['scene']
    });
    engine.register({
      name: 'queue.depth',
      kind: 'gauge',
      labelNames: ['queue'],
      staleness: '5m'
    });
    return engine;
  }

  it('registerSeries inherits kind and builds seriesKey', () => {
    const engine = setup();
    const s = engine.registerSeries({
      name: 'interview.completed',
      labels: { scene: 'interview', projectId: 'p-1' }
    });
    expect(s.kind).to.equal('counter');
    expect(s.seriesKey).to.equal('interview.completed|projectId=p-1|scene=interview');
    expect(s.id).to.be.a('number');
  });

  it('ensureSeries is idempotent', () => {
    const engine = setup();
    const a = engine.ensureSeries('interview.completed', { projectId: 'p-1', scene: 'interview' });
    const b = engine.ensureSeries('interview.completed', { projectId: 'p-1', scene: 'interview' });
    expect(a.id).to.equal(b.id);
  });

  it('hot path record/observe/set', () => {
    const engine = setup();
    const c = engine.registerSeries({
      name: 'interview.completed',
      labels: { projectId: 'p-1', scene: 'interview' }
    });
    const h = engine.registerSeries({ name: 'interview.score', labels: { scene: 'interview' } });
    const g = engine.registerSeries({ name: 'queue.depth', labels: { queue: 'interview' } });
    const now = Date.now();
    engine.record(c.id, 1, now);
    engine.record(c.id, 2, now);
    engine.observe(h.id, 80, now);
    engine.observe(h.id, 90, now);
    engine.set(g.id, 12, now);
    const ws = engine.timeWheel.windowStart(now);
    const snap = engine.aggregator.snapshotWindow(c.id, ws);
    expect(snap.sum).to.equal(3);
    expect(snap.count).to.equal(2);
    const hist = engine.aggregator.snapshotWindow(h.id, ws);
    expect(hist.count).to.equal(2);
    expect(hist.sum).to.equal(170);
    const gauge = engine.aggregator.getGauge(g.id);
    expect(gauge.last).to.equal(12);
  });

  it('kind mismatch throws', () => {
    const engine = setup();
    const g = engine.registerSeries({ name: 'queue.depth', labels: { queue: 'q' } });
    expect(() => engine.record(g.id, 1)).to.throw().with.property('code', codes.E_KIND_MISMATCH);
  });

  it('cardinality overflow uses __overflow__', () => {
    const engine = setup();
    engine.ensureSeries('interview.completed', { projectId: 'a', scene: 'interview' });
    engine.ensureSeries('interview.completed', { projectId: 'b', scene: 'interview' });
    engine.ensureSeries('interview.completed', { projectId: 'c', scene: 'interview' });
    const o = engine.ensureSeries('interview.completed', { projectId: 'd', scene: 'interview' });
    expect(o.overflow).to.equal(true);
    expect(o.seriesKey).to.contain('__overflow__');
  });

  it('late events are rejected and counted', () => {
    const engine = setup();
    const c = engine.registerSeries({
      name: 'interview.completed',
      labels: { projectId: 'p-1', scene: 'interview' }
    });
    const old = Date.now() - 60 * 60 * 1000;
    const res = engine.record(c.id, 1, old);
    expect(res.late).to.equal(true);
    expect(engine.timeWheel.lateEvents).to.be.greaterThan(0);
  });

  it('unregistered series throws', () => {
    const engine = setup();
    expect(() => engine.record(999, 1)).to.throw().with.property('code', codes.E_UNREGISTERED_SERIES);
  });
});
