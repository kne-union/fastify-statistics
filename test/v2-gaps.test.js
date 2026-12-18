const { expect } = require('chai');
const path = require('node:path');
const fs = require('node:fs');
const os = require('node:os');
const { createEngine } = require('../libs/engine/create-engine');
const { ProviderGate } = require('../libs/engine/provider-gate');
const { loadRulesFromPath } = require('../libs/engine/rules-loader');

describe('gaps: provider / rulesPath / worker / tenant / S5', function () {
  this.timeout(15000);

  it('ProviderGate timeout + circuit open', async () => {
    const gate = new ProviderGate({
      timeoutMs: 30,
      concurrency: 2,
      circuitMs: 200,
      failureThreshold: 2
    });
    let hits = 0;
    const slow = async () => {
      hits += 1;
      await new Promise(r => setTimeout(r, 80));
      return { value: 1 };
    };
    try {
      await gate.run('k', slow);
      expect.fail('should timeout');
    } catch (e) {
      expect(e.code).to.equal('E_PROVIDER_TIMEOUT');
    }
    try {
      await gate.run('k', slow);
    } catch {
      /* second failure opens circuit */
    }
    try {
      await gate.run('k', async () => ({ value: 2 }));
      expect.fail('circuit should be open');
    } catch (e) {
      expect(e.code).to.equal('E_PROVIDER_CIRCUIT');
    }
    expect(hits).to.be.at.least(1);
  });

  it('rulesPath loads json rules', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'stat-rules-'));
    const file = path.join(dir, 'interview.json');
    fs.writeFileSync(
      file,
      JSON.stringify([
        {
          record: 'interview:ratio',
          expr: {
            op: 'div',
            args: [
              { op: 'rate', metric: 'a', window: '5m' },
              { op: 'rate', metric: 'b', window: '5m' }
            ]
          }
        }
      ])
    );
    const rules = loadRulesFromPath(file);
    expect(rules).to.have.length(1);
    expect(rules[0].record).to.equal('interview:ratio');
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('rulesPath loads yaml when yaml package present', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'stat-rules-yml-'));
    const file = path.join(dir, 'r.yaml');
    fs.writeFileSync(
      file,
      `- record: demo:ratio
  expr:
    op: div
    args:
      - { op: rate, metric: a, window: "5m" }
      - { op: rate, metric: b, window: "5m" }
`
    );
    const rules = loadRulesFromPath(file);
    expect(rules[0].record).to.equal('demo:ratio');
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('multiTenant enforces series quota', () => {
    const engine = createEngine({
      readyImmediately: true,
      disableWal: true,
      multiTenant: true,
      maxSeriesPerNamespace: 2,
      maxMetricsPerNamespace: 10
    });
    engine.register({
      name: 't.hits',
      kind: 'counter',
      labelNames: ['id'],
      namespace: 'tenant-a'
    });
    engine.ensureSeries('t.hits', { id: '1' });
    engine.ensureSeries('t.hits', { id: '2' });
    expect(() => engine.ensureSeries('t.hits', { id: '3' })).to.throw(/namespace series limit/);
  });

  it('worker-exclusive starts and accepts record', async () => {
    const walDir = fs.mkdtempSync(path.join(os.tmpdir(), 'stat-worker-wal-'));
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      disableWal: true,
      runS4: false,
      readyImmediately: false
    });
    engine.register({ name: 'w.hits', kind: 'counter', labelNames: ['r'] });
    const s = engine.ensureSeries('w.hits', { r: 'x' });
    await engine.start();
    await new Promise(r => setTimeout(r, 30));
    engine.record(s.id, 1, Date.now());
    await new Promise(r => setTimeout(r, 30));
    expect(engine.threadingModel).to.equal('worker-exclusive');
    expect(engine._worker).to.be.ok;
    await engine.close();
    fs.rmSync(walDir, { recursive: true, force: true });
  });

  it('bootstrap sets S5 when runS4 false', async () => {
    const engine = createEngine({ disableWal: true, runS4: false });
    await engine.start();
    expect(engine.s5Armed).to.equal(true);
    expect(engine.describe().startup.stages).to.have.property('S5');
    await engine.close();
  });

  it('replay accepts events older than late window (backfill cold path)', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({ name: 'interview.completed', kind: 'counter', labelNames: ['projectId'] });
    const s = engine.ensureSeries('interview.completed', { projectId: 'p1' });
    const old = Date.now() - 3 * 60 * 60 * 1000;
    await engine.replay(s.id, [
      { eventId: 'e1', ts: old, value: 1 },
      { eventId: 'e2', ts: old + 1000, value: 1 },
      { eventId: 'e1', ts: old, value: 1 }
    ]);
    const snap = engine.aggregator.snapshotWindow(s.id, engine.timeWheel.windowStart(old));
    expect(snap.count).to.equal(2);
  });

  it('provider follows design contract: metric-level snapshot with signal', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    let calls = 0;
    let sawSignal = false;
    engine.register({
      name: 'task.waiting',
      kind: 'gauge',
      labelNames: ['type'],
      staleness: '1ms',
      providerSource: 'TaskModel',
      provider: async ({ signal }) => {
        calls += 1;
        sawSignal = signal instanceof AbortSignal;
        return {
          snapshotAt: Date.now(),
          values: [
            { labels: { type: 'a' }, value: 3 },
            { labels: { type: 'b' }, value: 5 }
          ]
        };
      }
    });
    const res = await engine.query.current({ metric: 'task.waiting' });
    expect(calls).to.equal(1);
    expect(sawSignal).to.equal(true);
    expect(res.values).to.have.length(2);
    expect(res.values.map(v => v.value)).to.deep.equal([3, 5]);
    expect(res.data['task.waiting|type=b']).to.equal(5);
    expect(res.snapshotAt).to.be.a('number');
  });

  it('provider registration rejects sync functions (E_PROVIDER_INVALID)', () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    expect(() =>
      engine.register({ name: 'bad.gauge', kind: 'gauge', provider: () => ({ value: 1 }) })
    ).to.throw(/provider must be an async function/);
  });

  it('provider failure keeps last value and counts failure', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({
      name: 'flaky.gauge',
      kind: 'gauge',
      staleness: '1ms',
      provider: async () => {
        throw new Error('db down');
      }
    });
    const s = engine.ensureSeries('flaky.gauge', {});
    engine.set(s.id, 9, Date.now() - 1000);
    const res = await engine.query.current({ metric: 'flaky.gauge' });
    expect(res.data).to.equal(9);
    expect(res.stale).to.equal(true);
    expect(engine.stats.counters.gauge_provider_refresh_failures_total).to.equal(1);
  });
});

