const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');
const { WalWriter } = require('../libs/engine/wal-writer');
const { SimpleSketch } = require('../libs/engine/sketch');

describe('B1–B3 / I4–I6 fixes', function () {
  this.timeout(15000);

  function tmpWal() {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'stat-fix-'));
  }

  it('B1: histogram WAL replay does not double-count sketch', async () => {
    const walDir = tmpWal();
    const engine = createEngine({
      walDir,
      instanceId: 'b1',
      flushIntervalMs: 60_000,
      runS4: false,
      walFsyncInterval: 20,
      batchMs: 5
    });
    engine.register({ name: 'latency', kind: 'histogram', labelNames: ['r'] });
    const s = engine.ensureSeries('latency', { r: 'a' });
    await engine.start();
    const now = Date.now();
    engine.observe(s.id, 10, now);
    engine.observe(s.id, 20, now);
    engine.observe(s.id, 30, now);
    await engine.wal.flush();
    await engine.wal.fsync();
    const ws = engine.timeWheel.windowStart(now);
    const before = engine.aggregator.snapshotWindow(s.id, ws);
    expect(before.count).to.equal(3);
    expect(before.sum).to.equal(60);
    expect(before.sketch.n).to.equal(3);
    await engine.close();

    const engine2 = createEngine({
      walDir,
      instanceId: 'b1',
      runS4: false,
      flushIntervalMs: 60_000
    });
    engine2.register({ name: 'latency', kind: 'histogram', labelNames: ['r'] });
    const s2 = engine2.ensureSeries('latency', { r: 'a' });
    await engine2.start();
    const snap = engine2.aggregator.snapshotWindow(s2.id, ws);
    expect(snap).to.not.equal(null);
    expect(snap.count).to.equal(3);
    expect(snap.sum).to.equal(60);
    expect(snap.sketch.n).to.equal(3);
    const sketch = SimpleSketch.fromJSON(snap.sketch);
    const p50 = sketch.quantile(0.5);
    expect(p50).to.be.closeTo(20, 2);
    await engine2.close();
  });

  it('B1 legacy: full-snapshot WAL recovers via sumDelta sample path', () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({ name: 'latency', kind: 'histogram', labelNames: [] });
    const s = engine.ensureSeries('latency', {});
    const now = Date.now();
    const full = new SimpleSketch();
    full.add(10);
    // Simulate old WAL records that wrote cumulative sketch snapshots
    engine.aggregator.applyDelta(s.seriesKey, 'histogram', now, {
      countDelta: 1,
      sumDelta: 10,
      sketchDelta: full.toJSON()
    });
    const full2 = full.clone();
    full2.add(20);
    engine.aggregator.applyDelta(s.seriesKey, 'histogram', now, {
      countDelta: 1,
      sumDelta: 20,
      sketchDelta: full2.toJSON()
    });
    const ws = engine.timeWheel.windowStart(now);
    const snap = engine.aggregator.snapshotWindow(s.id, ws);
    expect(snap.count).to.equal(2);
    expect(snap.sketch.n).to.equal(2);
  });

  it('B2: readAfter preferNewest returns tail when capped', async () => {
    const walDir = tmpWal();
    const wal = new WalWriter({
      walDir,
      ring: {
        drain: () => [],
        takeDroppedWindows: () => []
      },
      batchMs: 10000,
      walFsyncInterval: 10000
    });
    await wal.open();
    for (let i = 0; i < 10; i++) {
      wal.seq += 1;
      const bodyObj = {
        v: 2,
        seq: wal.seq,
        ts: Date.now(),
        seriesKey: `k${i}`,
        kind: 'counter',
        payload: { countDelta: 1, sumDelta: 1 }
      };
      const { crc32c } = require('../libs/engine/wal-writer');
      const line = JSON.stringify({
        ...bodyObj,
        crc32c: crc32c(Buffer.from(JSON.stringify(bodyObj), 'utf8'))
      });
      wal.pending.push(line);
    }
    await wal.flush();
    const { records, truncated } = await wal.readAfter(0, { maxRecords: 3, preferNewest: true });
    expect(truncated).to.equal(true);
    expect(records.map(r => r.seq)).to.deep.equal([8, 9, 10]);
    const old = await wal.readAfter(0, { maxRecords: 3, preferNewest: false });
    expect(old.records.map(r => r.seq)).to.deep.equal([1, 2, 3]);
    await wal.close();
  });

  it('B3: worker-exclusive query sees live memory before flush', async () => {
    const walDir = tmpWal();
    const engine = createEngine({
      threadingModel: 'worker-exclusive',
      walDir,
      disableWal: true,
      runS4: false
    });
    engine.register({ name: 'w.hits', kind: 'counter', labelNames: ['r'] });
    const s = engine.ensureSeries('w.hits', { r: 'x' });
    await engine.start();
    const now = Date.now();
    engine.record(s.id, 5, now);
    engine.record(s.id, 7, now);
    // Main aggregator must have live slots for QueryEngine
    const ws = engine.timeWheel.windowStart(now);
    const snap = engine.aggregator.snapshotWindow(s.id, ws);
    expect(snap).to.not.equal(null);
    expect(snap.sum).to.equal(12);
    const total = await engine.query.total({
      metric: 'w.hits',
      from: ws,
      to: ws + 60_000,
      labels: { r: 'x' }
    });
    expect(total.data).to.equal(12);
    await engine.close();
  });

  it('I4: checkpoint persists and truncateThrough shrinks WAL', async () => {
    const walDir = tmpWal();
    const wal = new WalWriter({
      walDir,
      ring: { drain: () => [], takeDroppedWindows: () => [] },
      batchMs: 10000,
      walFsyncInterval: 10000
    });
    await wal.open();
    for (let i = 0; i < 5; i++) {
      wal.seq += 1;
      const bodyObj = {
        v: 2,
        seq: wal.seq,
        ts: Date.now(),
        seriesKey: 'k',
        kind: 'counter',
        payload: { countDelta: 1, sumDelta: 1 }
      };
      const { crc32c } = require('../libs/engine/wal-writer');
      wal.pending.push(
        JSON.stringify({
          ...bodyObj,
          crc32c: crc32c(Buffer.from(JSON.stringify(bodyObj), 'utf8'))
        })
      );
    }
    await wal.flush();
    await wal.persistCheckpoint(3);
    expect(wal.checkpointSequence).to.equal(3);
    const { kept } = await wal.truncateThrough(3);
    expect(kept).to.equal(2);
    const after = await wal.readAfter(0, {});
    expect(after.records.map(r => r.seq)).to.deep.equal([4, 5]);

    // reopen loads durable checkpoint
    await wal.close();
    const wal2 = new WalWriter({
      walDir,
      ring: { drain: () => [], takeDroppedWindows: () => [] },
      batchMs: 10000,
      walFsyncInterval: 10000
    });
    await wal2.open();
    expect(wal2.checkpointSequence).to.equal(3);
    await wal2.close();
  });

  it('I5: gauge current() re-fetches provider when stale', async () => {
    let calls = 0;
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({
      name: 'cpu',
      kind: 'gauge',
      labelNames: [],
      staleness: '100ms',
      provider: async () => {
        calls += 1;
        return { snapshotAt: Date.now(), values: [{ labels: {}, value: 40 + calls }] };
      }
    });
    const s = engine.ensureSeries('cpu', {});
    engine.set(s.id, 10, Date.now() - 5000); // stale
    const res = await engine.query.current({ metric: 'cpu' });
    expect(calls).to.be.greaterThan(0);
    expect(res.data).to.equal(40 + calls);
    expect(res.stale).to.equal(false);
  });

  it('I6: quantile skips storage rows already covered by memory', async () => {
    const { SimpleSketch: Sk } = require('../libs/engine/sketch');
    const engine = createEngine({ disableWal: true, readyImmediately: true, runS4: false });
    engine.register({ name: 'lat', kind: 'histogram', labelNames: [] });
    const s = engine.ensureSeries('lat', {});
    const now = Date.now();
    const ws = engine.timeWheel.windowStart(now);
    // Memory: samples 100, 100, 100
    engine.observe(s.id, 100, now);
    engine.observe(s.id, 100, now);
    engine.observe(s.id, 100, now);

    // Fake storage returning same window with different sketch (would skew if double-counted)
    const bad = new Sk();
    bad.add(1);
    bad.add(1);
    bad.add(1);
    engine.storage = {
      queryWindows: async () => [
        {
          seriesKey: s.seriesKey,
          windowStart: new Date(ws),
          sum: 3,
          count: 3,
          completeness: 'complete',
          sketchBlob: JSON.stringify(bad.toJSON())
        }
      ],
      mergeRows: rows => {
        const { SimpleSketch } = require('../libs/engine/sketch');
        return rows.map(row => ({
          seriesKey: row.seriesKey,
          windowStart: +new Date(row.windowStart),
          sum: row.sum,
          count: row.count,
          completeness: row.completeness,
          sketch: SimpleSketch.fromJSON(JSON.parse(row.sketchBlob))
        }));
      }
    };

    const res = await engine.query.quantile({ metric: 'lat', q: 0.5, window: '1h' });
    // If deduped, P50 ~100; if double-counted with 1s, P50 collapses toward 1
    expect(res.data).to.be.greaterThan(50);
  });
});
