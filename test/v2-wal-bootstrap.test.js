const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');

describe('P0b WAL + bootstrap', function () {
  this.timeout(10000);

  function tmpWal() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'stat-wal-'));
  }

  it('writes WAL and recovers active window after restart', async () => {
    const walDir = tmpWal();
    const engine = createEngine({
      walDir,
      instanceId: 'node-a',
      flushIntervalMs: 60_000,
      runS4: false,
      walFsyncInterval: 50,
      batchMs: 10
    });
    engine.register({
      name: 'hits',
      kind: 'counter',
      labelNames: ['route']
    });
    const s = engine.ensureSeries('hits', { route: '/' });
    await engine.start();
    const now = Date.now();
    engine.record(s.id, 1, now);
    engine.record(s.id, 1, now);
    await engine.wal.flush();
    await engine.wal.fsync();
    await engine.close();

    const engine2 = createEngine({
      walDir,
      instanceId: 'node-a',
      runS4: false,
      disableWal: false
    });
    engine2.register({ name: 'hits', kind: 'counter', labelNames: ['route'] });
    engine2.ensureSeries('hits', { route: '/' });
    await engine2.start();
    const ws = engine2.timeWheel.windowStart(now);
    const series = engine2.ensureSeries('hits', { route: '/' });
    const snap = engine2.aggregator.snapshotWindow(series.id, ws);
    expect(snap).to.not.equal(null);
    expect(snap.sum).to.equal(2);
    expect(engine2.readiness).to.be.oneOf(['ready', 'degraded-ready']);
    await engine2.close();
  });

  it('ring drop marks incomplete windows', async () => {
    const engine = createEngine({
      disableWal: true,
      forceRing: true,
      readyImmediately: true,
      ringCapacity: 2000,
      maxItems: 20
    });
    engine.register({
      name: 'hits',
      kind: 'counter',
      labelNames: ['route'],
      critical: false
    });
    const s = engine.ensureSeries('hits', { route: '/x' });
    const now = Date.now();
    for (let i = 0; i < 500; i++) {
      engine.record(s.id, 1, now);
    }
    expect(engine.ring.dropped).to.be.greaterThan(0);
    expect(engine.aggregator.incompleteWindows.size).to.be.greaterThan(0);
  });

  it('bootstrap does not throw on empty wal', async () => {
    const walDir = tmpWal();
    const engine = createEngine({ walDir, instanceId: 'empty', runS4: false });
    engine.register({ name: 'hits', kind: 'counter', labelNames: [] });
    const result = await engine.start();
    expect(result.readiness).to.equal('ready');
    await engine.close();
  });
});
