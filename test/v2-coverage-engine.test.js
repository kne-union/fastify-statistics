const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createEngine } = require('../libs/engine/create-engine');
const { ProviderGate } = require('../libs/engine/provider-gate');
const { codes } = require('../libs/engine/errors');

describe('coverage: create-engine facade 分支', function () {
  this.timeout(10000);

  it('未 ready 时 record/observe/set 抛 E_NOT_READY', () => {
    const engine = createEngine({ disableWal: true });
    expect(() => engine.record(1, 1)).to.throw().with.property('code', codes.E_NOT_READY);
    expect(() => engine.observe(1, 1)).to.throw().with.property('code', codes.E_NOT_READY);
    expect(() => engine.set(1, 1)).to.throw().with.property('code', codes.E_NOT_READY);
  });

  it('recordByKey 未注册抛错；已注册走 facade', () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    expect(() => engine.recordByKey('missing', 1)).to.throw().with.property('code', codes.E_UNREGISTERED_SERIES);
    engine.register({ name: 'm', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('m', {});
    expect(() => engine.recordByKey(s.seriesKey, 1)).to.not.throw();
  });

  it('memory 持久化 metric 不进 ring/WAL', () => {
    const engine = createEngine({ disableWal: false, readyImmediately: true, forceRing: true });
    engine.register({ name: 'mem', kind: 'counter', labelNames: [], persistence: 'memory' });
    const s = engine.ensureSeries('mem', {});
    engine.record(s.id, 1);
    expect(engine.ring.length).to.equal(0);
  });

  it('eventId 去重按 (seriesKey,eventId)；满表抛错', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, eventIdMaxKeys: 1 });
    engine.register({ name: 'm', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('m', {});
    const ts = Date.now();
    await engine.replay(s.id, [{ ts, value: 1, eventId: 'e1' }]);
    const snap1 = engine.aggregator.snapshotWindow(s.id, engine.timeWheel.windowStart(ts));
    expect(snap1.sum).to.equal(1);
    // 重复 eventId 被忽略
    await engine.replay(s.id, [{ ts, value: 1, eventId: 'e1' }]);
    const snap2 = engine.aggregator.snapshotWindow(s.id, engine.timeWheel.windowStart(ts));
    expect(snap2.sum).to.equal(1);
    // 满表
    try {
      await engine.replay(s.id, [{ ts, value: 1, eventId: 'e2' }]);
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_EVENT_ID_DEDUP_FULL);
    }
  });

  it('importWindows 无 storage 抛错；rulesPath 加载规则', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    try {
      await engine.importWindows([]);
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_NOT_READY);
    }
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'stat-cov-engine-'));
    const rp = path.join(dir, 'rules.json');
    fs.writeFileSync(rp, JSON.stringify([{ record: 'r', expr: { op: 'sum', args: [] } }]));
    const e2 = createEngine({ disableWal: true, readyImmediately: true, rulesPath: rp, rules: [{ record: 'r2', expr: { op: 'sum', args: [] } }] });
    expect(e2.describe().rules).to.include('r');
    expect(e2.describe().rules).to.include('r2');
  });

  it('describe/getHealth/renderMetrics 暴露完整字段', () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true, multiTenant: false });
    engine.register({ name: 'm', kind: 'counter', labelNames: [] });
    const d = engine.describe();
    expect(d.threadingModel).to.equal('main');
    expect(d.metrics).to.have.length(1);
    expect(d.startup).to.have.property('incompleteWindows');
    expect(d.stats).to.have.property('series_total');
    const health = engine.getHealth();
    expect(health).to.have.property('stats');
    expect(engine.renderMetrics()).to.be.a('string');
  });

  it('flushToStorage 无 storage 直接返回；set 非 gauge 抛出', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    await engine.flushToStorage(); // 无 storage
    engine.register({ name: 'c', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('c', {});
    expect(() => engine.set(s.id, 1)).to.throw().with.property('code', codes.E_KIND_MISMATCH);
  });

  it('replay 无 events 不抛错', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    engine.register({ name: 'm', kind: 'counter', labelNames: [] });
    const s = engine.ensureSeries('m', {});
    await engine.replay(s.id, null); // events || []
  });

  it('flushToStorage 持久化 gauge 与 durable window（storage mock）', async () => {
    const upserted = [];
    const models = {
      seriesWindowAgg: { findOrCreate: async () => [{ update: async () => {} }, false] },
      gaugeLast: { findOrCreate: async () => [{ update: async () => {} }, false] }
    };
    const engine = createEngine({
      disableWal: true,
      readyImmediately: true,
      models,
      Op: { gte: 'gte', lt: 'lt', in: 'in', ne: 'ne', or: 'or', lte: 'lte' }
    });
    engine.storage.upsertWindowsBulk = async rows => { upserted.push(...rows); return { written: rows.length }; };
    engine.storage.upsertGauge = async row => { upserted.push(row); };
    engine.register({ name: 'c', kind: 'counter', labelNames: [], persistence: 'durable' });
    engine.register({ name: 'g', kind: 'gauge', labelNames: [], persistence: 'durable' });
    const c = engine.ensureSeries('c', {});
    const g = engine.ensureSeries('g', {});
    engine.record(c.id, 1, Date.now());
    engine.set(g.id, 5, Date.now());
    await engine.flushToStorage();
    expect(upserted.length).to.be.greaterThan(0);
  });

  it('repairActiveWindowsFromStorage 无 storage 返回 0', async () => {
    const engine = createEngine({ disableWal: true, readyImmediately: true });
    const res = await engine.repairActiveWindowsFromStorage();
    expect(res.hydrated).to.equal(0);
  });
});

describe('coverage: provider-gate 全部分支', function () {
  it('isOpen 与 circuit 打开/关闭', async () => {
    const gate = new ProviderGate({ failureThreshold: 2, circuitMs: 10000 });
    expect(gate.isOpen('k')).to.equal(false);
    const failing = async () => { throw new Error('fail'); };
    for (let i = 0; i < 2; i++) {
      try { await gate.run('k', failing); } catch { /* expected */ }
    }
    expect(gate.isOpen('k')).to.equal(true);
    try {
      await gate.run('k', async () => 1);
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal('E_PROVIDER_CIRCUIT');
    }
  });

  it('超时后 abort 并抛 E_PROVIDER_TIMEOUT', async () => {
    const gate = new ProviderGate({ timeoutMs: 15, failureThreshold: 10 });
    try {
      await gate.run('timeout', async ({ signal }) =>
        new Promise(resolve => signal.addEventListener('abort', () => resolve()))
      );
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal('E_PROVIDER_TIMEOUT');
    }
  });

  it('并发受限时 waiter 排队且 slot 正确交接', async () => {
    const gate = new ProviderGate({ concurrency: 1, timeoutMs: 1000, failureThreshold: 10 });
    let active = 0;
    let maxActive = 0;
    const task = async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await new Promise(r => setTimeout(r, 10));
      active -= 1;
      return true;
    };
    await Promise.all([gate.run('c', task), gate.run('c', task), gate.run('c', task)]);
    expect(maxActive).to.equal(1);
  });

  it('成功后重置失败计数', async () => {
    const gate = new ProviderGate({ failureThreshold: 3 });
    try { await gate.run('r', async () => { throw new Error('x'); }); } catch {}
    expect(gate._circuit('r').failures).to.equal(1);
    await gate.run('r', async () => 42);
    expect(gate._circuit('r').failures).to.equal(0);
  });
});
