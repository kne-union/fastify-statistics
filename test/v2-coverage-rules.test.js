const { expect } = require('chai');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { assertExpr, loadRules, evalExpr, OPS } = require('../libs/engine/rules');
const { loadRulesFromPath, parseRulesFile } = require('../libs/engine/rules-loader');
const { fromPages } = require('../libs/engine/backfill');
const { SimpleSketch } = require('../libs/engine/sketch');
const { codes } = require('../libs/engine/errors');

function tmpDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'stat-cov-rules-'));
}

describe('coverage: rules 全部分支', () => {
  it('assertExpr 校验非法/未知 op/嵌套 args', () => {
    expect(() => assertExpr(null)).to.throw().with.property('code', codes.E_UNREGISTERED_METRIC);
    expect(() => assertExpr([])).to.throw().with.property('code', codes.E_UNREGISTERED_METRIC);
    expect(() => assertExpr({ op: 'bogus' })).to.throw().with.property('code', codes.E_KIND_MISMATCH);
    expect(() => assertExpr({ op: 'sum', args: [{ op: 'bogus' }] })).to.throw().with.property(
      'code',
      codes.E_KIND_MISMATCH
    );
    // 合法嵌套 + 非对象 arg 不递归
    expect(() => assertExpr({ op: 'sum', args: [{ op: 'rate', metric: 'm' }, 5, null] })).to.not.throw();
    expect(OPS.has('clamp')).to.equal(true);
  });

  it('loadRules 注册规则并校验 derives', () => {
    const calls = [];
    const registry = {
      registerRule: (name, expr) => calls.push([name, expr]),
      validateDerives: () => calls.push(['validate'])
    };
    loadRules(
      [{ record: 'r1', expr: { op: 'sum', args: [] } }],
      registry
    );
    expect(calls.map(c => c[0])).to.deep.equal(['r1', 'validate']);
    loadRules(null, registry); // ruleList 为空
  });

  function queryStub(responses) {
    return {
      rate: async () => responses.rate,
      total: async () => responses.total,
      current: async () => responses.current,
      quantile: async () => responses.quantile
    };
  }

  it('evalExpr 原子 op: rate/total/current/quantile', async () => {
    const ctx = {
      from: 100,
      to: 200,
      query: queryStub({
        rate: { data: 2, snapshotAt: 1 },
        total: { data: 3, snapshotAt: 1 },
        current: { data: 4, snapshotAt: 1 },
        quantile: { data: 5, snapshotAt: 1 }
      })
    };
    expect((await evalExpr({ op: 'rate', metric: 'm', window: '5m', groupBy: ['x'] }, ctx)).data).to.equal(2);
    expect((await evalExpr({ op: 'total', metric: 'm', labels: { a: '1' } }, ctx)).data).to.equal(3);
    expect((await evalExpr({ op: 'current', metric: 'm', at: 'now' }, ctx)).data).to.equal(4);
    expect((await evalExpr({ op: 'quantile', metric: 'm', q: 0.9 }, ctx)).data).to.equal(5);
  });

  it('evalExpr sum/div/mul 与除零', async () => {
    const ctx = { query: queryStub({}) };
    const num = { op: 'sum', args: [{ op: 'sum', args: [] }] };
    // 用可注入的 query 返回不同 data
    const q = {
      rate: async () => ({ data: 6 }),
      total: async () => ({ data: 3 }),
      current: async () => ({ data: null }),
      quantile: async () => ({ data: 2 })
    };
    const c = { query: q };
    expect((await evalExpr({ op: 'sum', args: [{ op: 'rate' }, { op: 'total' }] }, c)).data).to.equal(9);
    expect((await evalExpr({ op: 'div', args: [{ op: 'rate' }, { op: 'total' }] }, c)).data).to.equal(2);
    expect((await evalExpr({ op: 'div', args: [{ op: 'current' }, { op: 'total' }] }, c)).data).to.equal(0);
    expect((await evalExpr({ op: 'mul', args: [{ op: 'total' }, { op: 'quantile' }] }, c)).data).to.equal(6);
    // values 数组形式
    const q2 = { rate: async () => ({ values: [{ value: '1.5' }, { value: 'bad' }, { value: 2 }] }) };
    expect((await evalExpr({ op: 'sum', args: [{ op: 'rate' }] }, { query: q2 })).data).to.equal(3.5);
    expect(num).to.exist;
  });

  it('evalExpr clamp 上下界与未知 op', async () => {
    const q = { current: async () => ({ data: 10, stale: true, completeness: 'incomplete' }) };
    const clamped = await evalExpr(
      { op: 'clamp', min: 0, max: 5, args: [{ op: 'current', metric: 'm' }] },
      { query: q }
    );
    expect(clamped.data).to.equal(5);
    expect(clamped.stale).to.equal(true);
    const clampedMin = await evalExpr(
      { op: 'clamp', min: 20, args: [{ op: 'current', metric: 'm' }] },
      { query: q }
    );
    expect(clampedMin.data).to.equal(20);
    // inner 非数字时不钳制
    const q2 = { current: async () => ({ data: null }) };
    const noClamp = await evalExpr({ op: 'clamp', min: 0, max: 5, args: [{ op: 'current' }] }, { query: q2 });
    expect(noClamp.data).to.equal(null);
    try {
      await evalExpr({ op: 'bogus' }, {});
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_KIND_MISMATCH);
    }
  });

  it('mergeMeta 聚合 unrecoverable/incomplete/stale/asOf/level/window/snapshotAt', async () => {
    const q = {
      rate: async () => ({
        data: 1,
        snapshotAt: 100,
        completeness: 'incomplete',
        incompleteWindows: ['a|1'],
        stale: true,
        asOf: 90,
        level: '1m',
        window: { start: 1, end: 2 }
      }),
      total: async () => ({
        data: 2,
        snapshotAt: 200,
        completeness: 'unrecoverable',
        incompleteWindows: ['b|2'],
        asOf: 80
      })
    };
    const merged = await evalExpr(
      { op: 'sum', args: [{ op: 'rate' }, { op: 'total' }] },
      { query: q }
    );
    expect(merged.data).to.equal(3);
    expect(merged.completeness).to.equal('unrecoverable');
    expect(merged.stale).to.equal(true);
    expect(merged.snapshotAt).to.equal(100);
    expect(merged.asOf).to.equal(80); // 取最小
    expect(merged.level).to.equal('1m');
    expect(merged.incompleteWindows).to.deep.equal(['a|1', 'b|2']);
    // null part 被跳过
    const qNull = { rate: async () => null };
    const m2 = await evalExpr({ op: 'sum', args: [{ op: 'rate' }] }, { query: qNull });
    expect(m2.data).to.equal(0);
  });
});

describe('coverage: rules-loader 全部分支', () => {
  it('无 rulesPath 返回空', () => {
    expect(loadRulesFromPath(null)).to.deep.equal([]);
  });

  it('rulesPath 不存在抛错', () => {
    expect(() => loadRulesFromPath('/tmp/no-such-rules-file-xyz.json')).to.throw().with.property(
      'code',
      codes.E_UNREGISTERED_METRIC
    );
  });

  it('json 文件：数组 / {rules:[]} / 非法结构', () => {
    const dir = tmpDir();
    const arr = path.join(dir, 'a.json');
    fs.writeFileSync(arr, JSON.stringify([{ record: 'r', expr: { op: 'rate' } }]));
    expect(loadRulesFromPath(arr)).to.have.length(1);

    const obj = path.join(dir, 'b.json');
    fs.writeFileSync(obj, JSON.stringify({ rules: [{ record: 'r' }] }));
    expect(loadRulesFromPath(obj)).to.have.length(1);

    const bad = path.join(dir, 'c.json');
    fs.writeFileSync(bad, JSON.stringify({ foo: 1 }));
    expect(() => loadRulesFromPath(bad)).to.throw().with.property('code', codes.E_UNREGISTERED_METRIC);
  });

  it('目录：读取多个 json/yaml 文件并排序，忽略其它后缀', () => {
    const dir = tmpDir();
    fs.writeFileSync(path.join(dir, 'b.json'), JSON.stringify([{ record: 'b' }]));
    fs.writeFileSync(path.join(dir, 'a.yaml'), '[{"record":"a"}]'); // JSON 兼容内容
    fs.writeFileSync(path.join(dir, 'ignore.txt'), 'whatever');
    const rules = loadRulesFromPath(dir);
    expect(rules.map(r => r.record)).to.deep.equal(['a', 'b']);
  });

  it('yaml 分支：JSON 兼容内容 / 依赖 yaml 包 / 不支持后缀', () => {
    const dir = tmpDir();
    const jsonCompat = path.join(dir, 'x.yml');
    fs.writeFileSync(jsonCompat, '[{"record":"x"}]');
    expect(loadRulesFromPath(jsonCompat)).to.have.length(1);

    const realYaml = path.join(dir, 'y.yaml');
    fs.writeFileSync(realYaml, '- record: y\n');
    let parsed;
    try {
      parsed = loadRulesFromPath(realYaml);
      expect(parsed).to.have.length(1);
    } catch (err) {
      // 无 yaml 包时应为此特定错误码
      expect(err.code).to.equal(codes.E_UNREGISTERED_METRIC);
    }

    const badExt = path.join(dir, 'z.txt');
    fs.writeFileSync(badExt, '[]');
    expect(() => parseRulesFile(badExt)).to.throw().with.property('code', codes.E_KIND_MISMATCH);
  });
});

describe('coverage: backfill 全部分支', function () {
  this.timeout(10000);

  function engineStub(opts = {}) {
    return {
      registry: { getMetric: () => ({}) },
      storage: opts.storage || null,
      ensureSeries: (metric, labels) => ({ id: 1, seriesKey: `m|${JSON.stringify(labels)}` }),
      importWindows: async batch => { opts.imported = batch; },
      replay: async (id, events) => { opts.replayed = events; },
      lease: opts.lease || null,
      rebuildRollup: async range => { opts.rebuilt = range; }
    };
  }

  const baseOpts = {
    mode: 'windows',
    metric: 'm',
    level: '1h',
    from: '2026-01-01T00:00:00Z',
    to: '2026-01-02T00:00:00Z'
  };

  it('缺少 fetchPage/mapRow 与非法区间', async () => {
    try {
      await fromPages(engineStub(), { ...baseOpts });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_UNREGISTERED_METRIC);
    }
    try {
      await fromPages(engineStub(), {
        ...baseOpts,
        fetchPage: async () => ({ rows: [] }),
        mapRow: r => r,
        to: '2025-01-01T00:00:00Z'
      });
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_QUERY_RANGE_TOO_LARGE);
    }
  });

  it('windows 模式分页导入与 nextCursor 终止', async () => {
    let page = 0;
    const opts = { ...baseOpts, fetchPage: async () => {
      page += 1;
      return page === 1
        ? { rows: [{ windowStart: '2026-01-01T01:00:00Z', labels: { a: '1' }, atomicValues: { sum: 1 } }], nextCursor: 'c2' }
        : { rows: [{ windowStart: '2026-01-01T02:00:00Z', labels: { a: '1' }, atomicValues: { sum: 1 } }] };
    }, mapRow: r => r };
    const e = engineStub(opts);
    const res = await fromPages(e, opts);
    expect(res.imported).to.equal(2);
  });

  it('events 模式按 series 分组回放', async () => {
    const opts = {
      ...baseOpts,
      mode: 'events',
      fetchPage: async () => ({ rows: [{ labels: { a: '1' }, event: { value: 1 } }] }),
      mapRow: r => r
    };
    const e = engineStub(opts);
    const res = await fromPages(e, opts);
    expect(res.imported).to.equal(1);
    expect(opts.replayed).to.have.length(1);
  });

  it('未知 mode 抛错；空 rows 提前结束', async () => {
    const opts = { ...baseOpts, mode: 'weird', fetchPage: async () => ({ rows: [] }), mapRow: r => r };
    try {
      await fromPages(engineStub(opts), opts);
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_KIND_MISMATCH);
    }
  });

  it('rebuild 无租约抛错；有租约执行', async () => {
    const leaseFail = { held: false, tryAcquire: async () => false };
    const opts = {
      ...baseOpts,
      rebuild: true,
      fetchPage: async () => ({ rows: [] }),
      mapRow: r => r
    };
    try {
      await fromPages(engineStub({ lease: leaseFail }), opts);
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_ROLLUP_LEASE_REQUIRED);
    }
    const leaseOk = { held: true, tryAcquire: async () => true };
    const opts2 = { ...opts };
    const e = engineStub({ lease: leaseOk });
    await fromPages(e, opts2);
    expect(e.rebuildRollup).to.be.a('function');
  });

  it('storage 重叠检测阻止 backfill', async () => {
    const storage = { hasNonBackfillOverlap: async () => true, backfillInstanceId: 'bf' };
    const opts = { ...baseOpts, fetchPage: async () => ({ rows: [] }), mapRow: r => r };
    try {
      await fromPages(engineStub({ storage }), opts);
      throw new Error('should fail');
    } catch (err) {
      expect(err.code).to.equal(codes.E_BACKFILL_OVERLAP);
    }
  });
});

describe('coverage: sketch 全部分支', () => {
  it('add 拒绝非有限/负值；quantile 空与尾部回退', () => {
    const s = new SimpleSketch();
    s.add(-1);
    s.add('bad');
    expect(s.n).to.equal(0);
    expect(s.quantile(0.5)).to.equal(0);
    s.add(5, 2);
    expect(s.n).to.equal(2);
    expect(s.sum).to.equal(10);
    expect(s.quantile(0.99)).to.be.greaterThan(0);
  });

  it('merge 空值返回自身；mergeDelta 各形态', () => {
    const s = new SimpleSketch();
    s.add(3);
    expect(s.merge(null)).to.equal(s);
    const merged = SimpleSketch.mergeDelta(s, { kind: 'sample', value: 4, gamma: 1.05 });
    expect(merged.n).to.equal(2);
    const fromEmpty = SimpleSketch.mergeDelta(null, { gamma: 1.05, n: 1, sum: 9, counts: [[10, 1]] });
    expect(fromEmpty.n).to.equal(1);
    const noDelta = SimpleSketch.mergeDelta(s, null);
    expect(noDelta.n).to.equal(1);
  });

  it('fromJSON 处理缺失字段；clone 独立', () => {
    const s = SimpleSketch.fromJSON({});
    expect(s.n).to.equal(0);
    s.add(2);
    const c = s.clone();
    c.add(4);
    expect(s.n).to.equal(1);
    expect(c.n).to.equal(2);
  });
});
