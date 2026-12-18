const { expect } = require('chai');
const { createEngine } = require('../libs/engine/create-engine');
const { SimpleSketch } = require('../libs/engine/sketch');
const { Coordinator } = require('../libs/engine/coordinator');

describe('P2 sketch + P3 rules/describe + P4 coordinator', () => {
  it('sketch merge and quantile', () => {
    const a = new SimpleSketch();
    const b = new SimpleSketch();
    for (let i = 1; i <= 100; i++) a.add(i);
    for (let i = 101; i <= 200; i++) b.add(i);
    const m = a.clone().merge(b);
    const q50 = m.quantile(0.5);
    expect(q50).to.be.greaterThan(50);
    expect(q50).to.be.lessThan(150);
  });

  it('observe feeds sketch for quantile query', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    engine.register({ name: 'latency', kind: 'histogram', labelNames: ['route'] });
    const s = engine.ensureSeries('latency', { route: '/' });
    const now = Date.now();
    for (let i = 1; i <= 100; i++) engine.observe(s.id, i, now);
    const res = await engine.query.quantile({ metric: 'latency', q: 0.9, window: '1h' });
    expect(res.data).to.be.greaterThan(70);
  });

  it('derived rules via query.derived', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    engine.register({
      name: 'interview.completed',
      kind: 'counter',
      labelNames: [],
      derives: ['interview:completion_rate:ratio5m']
    });
    engine.register({ name: 'interview.invited', kind: 'counter', labelNames: [] });
    engine.loadRules([
      {
        record: 'interview:completion_rate:ratio5m',
        expr: {
          op: 'div',
          args: [
            { op: 'rate', metric: 'interview.completed', window: '5m' },
            { op: 'rate', metric: 'interview.invited', window: '5m' }
          ]
        }
      }
    ]);
    const c = engine.ensureSeries('interview.completed', {});
    const i = engine.ensureSeries('interview.invited', {});
    const now = Date.now();
    engine.record(c.id, 2, now);
    engine.record(i.id, 4, now);
    const ratio = await engine.query.derived({ metric: 'interview:completion_rate:ratio5m' });
    expect(ratio.data).to.be.closeTo(0.5, 0.05);
    const desc = engine.describe();
    expect(desc.metrics.length).to.equal(2);
    expect(desc.rules).to.include('interview:completion_rate:ratio5m');
  });

  it('coordinator owner is stable', () => {
    const c = new Coordinator({ virtualNodes: 32 });
    c.addNode('a');
    c.addNode('b');
    const o1 = c.owner('interview.completed|projectId=1');
    const o2 = c.owner('interview.completed|projectId=1');
    expect(o1).to.equal(o2);
    expect(['a', 'b']).to.include(o1);
  });

  it('namespace reserved on register', () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    engine.register({
      name: 'tenant.hits',
      kind: 'counter',
      labelNames: ['tenant'],
      namespace: 'acme'
    });
    const m = engine.registry.getMetric('tenant.hits');
    expect(m.namespace).to.equal('acme');
  });

  it('memory persistence metrics render prometheus text', () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, instanceId: 'host:1' });
    engine.register({
      name: 'http_requests',
      kind: 'counter',
      labelNames: ['route'],
      persistence: 'memory'
    });
    const s = engine.ensureSeries('http_requests', { route: '/x' });
    engine.record(s.id, 3, Date.now());
    const body = engine.renderMetrics();
    expect(body).to.contain('http_requests_total');
    expect(body).to.contain('route="/x"');
  });
});
