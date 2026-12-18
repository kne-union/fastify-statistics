const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const fsp = require('node:fs/promises');
const { WalWriter, crc32c } = require('../libs/engine/wal-writer');
const { replayWalInto } = require('../libs/engine/wal-replay');
const { bootstrap } = require('../libs/engine/bootstrap');
const { RingBuffer } = require('../libs/engine/ring-buffer');
const { TimeWheel } = require('../libs/engine/time-wheel');

function tmpDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'stat-cov-wal-'));
}

function makeRec(seq, ts, seriesKey = 'hits|', payload = { sumDelta: 1, countDelta: 1 }) {
  const bodyObj = { v: 2, seq, ts, seriesKey, kind: 'counter', payload };
  const bodyStr = JSON.stringify(bodyObj);
  return { ...bodyObj, crc32c: crc32c(Buffer.from(bodyStr, 'utf8')) };
}

describe('coverage: wal-writer 全部分支', function () {
  this.timeout(10000);

  it('open 无 walDir 时直接返回', async () => {
    const wal = new WalWriter();
    await wal.open();
    expect(wal.fd).to.equal(null);
  });

  it('loadCheckpoint 损坏 JSON 回退 0', async () => {
    const dir = tmpDir();
    await fsp.writeFile(path.join(dir, 'checkpoint.json'), '{bad json', 'utf8');
    const wal = new WalWriter({ walDir: dir });
    await wal.open();
    expect(wal.checkpointSequence).to.equal(0);
    await wal.close();
  });

  it('persistCheckpoint 无路径直接返回', async () => {
    const wal = new WalWriter();
    await wal.persistCheckpoint(5); // 无 checkpointPath
    expect(wal.checkpointSequence).to.equal(0);
  });

  it('enqueueFromRing 无 ring 直接返回；flush 无 fd 直接返回', async () => {
    const wal = new WalWriter();
    wal.enqueueFromRing();
    await wal.flush();
    expect(wal.pending).to.have.length(0);
  });

  it('enqueueFromRing 从 ring 排水并写 WAL，fsync 记录耗时', async () => {
    const dir = tmpDir();
    const ring = new RingBuffer();
    ring.push({ seriesKey: 'hits|', ts: Date.now(), kind: 'counter', payload: { sumDelta: 1, countDelta: 1 } });
    const stats = { values: {}, set(k, v) { this.values[k] = v; } };
    const wal = new WalWriter({ walDir: dir, ring, stats });
    await wal.open();
    await wal.fsync();
    expect(wal.seq).to.be.greaterThan(0);
    expect(stats.values).to.have.property('wal_pending_bytes');
    expect(stats.values).to.have.property('wal_fsync_duration_seconds');
    const res = await wal.readAfter(0);
    expect(res.records).to.have.length(1);
    await wal.close();
  });

  it('truncateThrough 无文件路径直接返回；_restoreSeq 空文件', async () => {
    const wal = new WalWriter();
    const res = await wal.truncateThrough(5);
    expect(res.kept).to.equal(0);
    await wal._restoreSeq();
    expect(wal.seq).to.equal(0);
  });

  it('_restoreSeq 跳过损坏行并计数；readAfter 识别损坏 crc 与非法 JSON', async () => {
    const dir = tmpDir();
    const wal = new WalWriter({ walDir: dir });
    await wal.open();
    const good = makeRec(1, Date.now());
    const badCrc = { ...makeRec(2, Date.now()), payload: { sumDelta: 999, countDelta: 1 } }; // 篡改 payload 使 crc 不符
    const lines = [
      JSON.stringify(good),
      JSON.stringify(badCrc),
      'not-a-json'
    ];
    await fsp.writeFile(path.join(dir, 'wal.log'), `${lines.join('\n')}\n`, 'utf8');
    wal.seq = 0;
    await wal._restoreSeq();
    expect(wal.corruptSegments).to.be.greaterThan(0);

    const res = await wal.readAfter(0);
    expect(res.records).to.have.length(1); // 只有 good 合法
    expect(res.corruptWindows).to.have.length(1); // badCrc 有 seriesKey/ts
    expect(wal.corruptSegments).to.be.greaterThan(0);
    // 关闭损坏行无 seriesKey 的情况
    const badNoKey = { ...makeRec(3, Date.now()), seriesKey: null, payload: { sumDelta: 5 } };
    await fsp.appendFile(path.join(dir, 'wal.log'), `${JSON.stringify(badNoKey)}\n`, 'utf8');
    const res2 = await wal.readAfter(0);
    expect(res2.corruptWindows).to.have.length(1); // 新增的损坏行无 seriesKey，不进入 corruptWindows
    await wal.close();
  });

  it('readAfter 无文件返回空；maxRecords/maxBytes 截断并报告 skipped', async () => {
    const wal = new WalWriter();
    const empty = await wal.readAfter(0);
    expect(empty.records).to.have.length(0);
    expect(empty.truncated).to.equal(false);

    const dir = tmpDir();
    const w2 = new WalWriter({ walDir: dir });
    await w2.open();
    const now = Date.now();
    const lines = [];
    for (let i = 1; i <= 5; i++) lines.push(JSON.stringify(makeRec(i, now + i * 1000)));
    await fsp.writeFile(path.join(dir, 'wal.log'), `${lines.join('\n')}\n`, 'utf8');

    const byCount = await w2.readAfter(0, { maxRecords: 2, preferNewest: true });
    expect(byCount.records).to.have.length(2);
    expect(byCount.truncated).to.equal(true);
    expect(byCount.records[0].seq).to.equal(4); // 保留最新
    expect(byCount.skipped).to.have.length(3);

    const byBytes = await w2.readAfter(0, { maxBytes: 10, preferNewest: true });
    expect(byBytes.truncated).to.equal(true);
    expect(byBytes.records.length).to.be.lessThan(5);

    const oldest = await w2.readAfter(0, { maxRecords: 2, preferNewest: false });
    expect(oldest.records[0].seq).to.equal(1);
    await w2.close();
  });

  it('truncateThrough 保留 seq 大于阈值的记录并持久化 checkpoint', async () => {
    const dir = tmpDir();
    const wal = new WalWriter({ walDir: dir });
    await wal.open();
    const now = Date.now();
    await fsp.writeFile(
      path.join(dir, 'wal.log'),
      `${[1, 2, 3].map(i => JSON.stringify(makeRec(i, now + i))).join('\n')}\n`,
      'utf8'
    );
    const res = await wal.truncateThrough(2);
    expect(res.kept).to.equal(1);
    expect(wal.checkpointSequence).to.equal(2);
    const after = await wal.readAfter(0);
    expect(after.records).to.have.length(1);
    expect(after.records[0].seq).to.equal(3);
    await wal.close();
  });
});

describe('coverage: wal-replay 全部分支', function () {
  this.timeout(10000);

  function fakeAggregator(opts = {}) {
    return {
      applied: [],
      unrecoverable: [],
      allMarked: false,
      applyDelta(...args) {
        if (opts.throwOnApply) throw new Error('apply failed');
        this.applied.push(args);
      },
      markUnrecoverable(key, ws) { this.unrecoverable.push(`${key}|${ws}`); },
      markAllActiveUnrecoverable() { this.allMarked = true; }
    };
  }

  it('无 wal 直接返回默认结果', async () => {
    const out = await replayWalInto({});
    expect(out.applied).to.equal(0);
    expect(out.degraded).to.equal(false);
  });

  it('applyDelta 抛错标记 unrecoverable 并进入 degraded', async () => {
    const agg = fakeAggregator({ throwOnApply: true });
    const tw = new TimeWheel();
    const ts = Date.now();
    const wal = {
      checkpointSequence: 0,
      corruptSegments: 0,
      readAfter: async () => ({ records: [makeRec(1, ts)], corruptWindows: [], skipped: [], truncated: false }),
      persistCheckpoint: async () => {}
    };
    const out = await replayWalInto({ wal, aggregator: agg, timeWheel: tw });
    expect(out.degraded).to.equal(true);
    expect(out.incompleteWindows).to.have.length(1);
    expect(agg.unrecoverable).to.have.length(1);
  });

  it('skipped 窗口标记为 unrecoverable', async () => {
    const agg = fakeAggregator();
    const tw = new TimeWheel();
    const ts = Date.now();
    const wal = {
      checkpointSequence: 0,
      corruptSegments: 0,
      readAfter: async () => ({
        records: [],
        corruptWindows: [],
        skipped: [{ seriesKey: 'hits|', ts }],
        truncated: true
      }),
      persistCheckpoint: async () => {}
    };
    const out = await replayWalInto({ wal, aggregator: agg, timeWheel: tw });
    expect(out.degraded).to.equal(true);
    expect(out.incompleteWindows).to.have.length(1);
    expect(agg.unrecoverable).to.have.length(1);
  });

  it('corruptWindows 逐条标记；无 corruptWindows 但有 corruptSegments 时全量标记', async () => {
    const tw = new TimeWheel();
    const ts = Date.now();
    const ws = tw.windowStart(ts);

    const agg1 = fakeAggregator();
    const wal1 = {
      checkpointSequence: 0,
      corruptSegments: 1,
      readAfter: async () => ({
        records: [],
        corruptWindows: [{ seriesKey: 'hits|', windowStart: ws }],
        skipped: [],
        truncated: false
      }),
      persistCheckpoint: async () => {}
    };
    const out1 = await replayWalInto({ wal: wal1, aggregator: agg1, timeWheel: tw });
    expect(out1.corruptWindows).to.have.length(1);
    expect(out1.incompleteWindows).to.include(`hits||${ws}`);

    const agg2 = fakeAggregator();
    const wal2 = {
      checkpointSequence: 0,
      corruptSegments: 1,
      readAfter: async () => ({ records: [], corruptWindows: [], skipped: [], truncated: false }),
      persistCheckpoint: async () => {}
    };
    await replayWalInto({ wal: wal2, aggregator: agg2, timeWheel: tw });
    expect(agg2.allMarked).to.equal(true);
  });

  it('磁盘 checkpoint 更高时不重复回放低 seq', async () => {
    const agg = fakeAggregator();
    const tw = new TimeWheel();
    const wal = {
      checkpointSequence: 100,
      corruptSegments: 0,
      readAfter: async () => ({ records: [], corruptWindows: [], skipped: [], truncated: false }),
      persistCheckpoint: async () => {}
    };
    const out = await replayWalInto({ wal, aggregator: agg, timeWheel: tw, checkpointSequence: 5 });
    expect(out.checkpointSequence).to.equal(100);
    expect(agg.applied).to.have.length(0);
  });
});

describe('coverage: bootstrap 全部分支', function () {
  this.timeout(10000);

  function fakeEngine(opts = {}) {
    const events = { inc: [], set: [] };
    return {
      events,
      registry: { validateDerives() {} },
      wal: opts.wal || null,
      aggregator: {},
      timeWheel: new TimeWheel(),
      checkpointSequence: 0,
      storage: opts.storage || null,
      leaseKey: 'lk',
      stats: {
        inc(k, v) { events.inc.push([k, v]); },
        set(k, v) { events.set.push([k, v]); }
      },
      repairActiveWindowsFromStorage: opts.repair || (async () => {}),
      runStartupCompensate: opts.compensate || (async () => {}),
      log: { error() {} }
    };
  }

  it('S1 degraded 传播到 readiness，S4 后台阶段执行并置 s5Armed', async () => {
    const engine = fakeEngine();
    // 构造一个 degraded 的 replay：无 wal 时 replay 返回非 degraded；这里用一个 stub wal 触发 truncated
    engine.wal = {
      checkpointSequence: 0,
      corruptSegments: 0,
      readAfter: async () => ({ records: [], corruptWindows: [], skipped: [], truncated: true }),
      persistCheckpoint: async () => {}
    };
    const res = await bootstrap(engine, { runS4: true });
    expect(engine.degraded).to.equal(true);
    expect(res.readiness).to.equal('degraded-ready');
    expect(engine.startupIncompleteWindows).to.be.an('array');

    await new Promise(resolve => setImmediate(resolve));
    await new Promise(resolve => setImmediate(resolve));
    expect(engine.s5Armed).to.equal(true);
    expect(engine.startupStages.S4).to.be.a('number');
    expect(engine.startupStages.S5).to.be.a('number');
  });

  it('S4 后台抛错被 catch 且 finally 仍置 s5Armed', async () => {
    let errorLogged = false;
    const engine = fakeEngine({ compensate: async () => { throw new Error('compensate failed'); } });
    engine.log.error = () => { errorLogged = true; };
    await bootstrap(engine, { runS4: true });
    await new Promise(resolve => setImmediate(resolve));
    await new Promise(resolve => setImmediate(resolve));
    expect(errorLogged).to.equal(true);
    expect(engine.s5Armed).to.equal(true);
  });

  it('S3 初始化所有 level 的 watermark', async () => {
    const seeded = [];
    const stored = new Set();
    const engine = fakeEngine({
      storage: {
        getWatermark: async (_key, level) => (stored.has(level) ? Date.now() : null),
        setWatermark: async (_key, level, value) => { seeded.push(level); stored.add(level); }
      }
    });
    await bootstrap(engine, { runS4: false });
    expect(seeded).to.have.length(6);
    expect(engine.readiness).to.equal('ready');
    expect(engine.startupStages.S4).to.equal(0);
    expect(engine.startupStages.S5).to.equal(0);
  });
});
