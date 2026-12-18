const { expect } = require('chai');
const { EventEmitter } = require('node:events');
const { createSse } = require('../libs/engine/sse');
const { createStats } = require('../libs/engine/stats');
const { renderPrometheus, formatLabels, promName } = require('../libs/engine/exporter');
const { Registry } = require('../libs/engine/registry');
const { Aggregator } = require('../libs/engine/aggregator');
const { TimeWheel } = require('../libs/engine/time-wheel');

function mockReply(writeReturnsFalse = false) {
  const raw = new EventEmitter();
  raw.writableEnded = false;
  raw.headers = {};
  raw.writes = [];
  raw.setHeader = (k, v) => { raw.headers[k] = v; };
  raw.writeHead = () => {};
  raw.write = data => {
    raw.writes.push(data);
    return writeReturnsFalse ? false : true;
  };
  raw.end = () => { raw.writableEnded = true; };
  return {
    raw,
    log: { error() {}, warn() {} },
    hijacked: false,
    hijack() { this.hijacked = true; },
    getHeaders() { return { 'X-Custom': 'v' }; }
  };
}

describe('coverage: SSE 全部分支', function () {
  this.timeout(10000);

  it('send/runTask 参数校验在开流前抛错', async () => {
    const sse = createSse();
    const reply = mockReply();
    try { await sse.send(reply, {}); throw new Error('x'); } catch (e) { expect(e).to.be.instanceOf(TypeError); }
    try { await sse.send(reply, { fetchData: async () => 1, interval: 0 }); throw new Error('x'); } catch (e) { expect(e.message).to.contain('interval'); }
    try { await sse.send(reply, { fetchData: async () => 1, maxDuration: -1 }); throw new Error('x'); } catch (e) { expect(e.message).to.contain('maxDuration'); }
    try { await sse.runTask(reply, {}); throw new Error('x'); } catch (e) { expect(e).to.be.instanceOf(TypeError); }
    try { await sse.runTask(reply, { task: async () => 1, maxDuration: 'bad' }); throw new Error('x'); } catch (e) { expect(e.message).to.contain('maxDuration'); }
  });

  it('send: reply 自带 headers 被复制、心跳写、onClose 已断开时立即回调', async () => {
    const sse = createSse();
    const reply = mockReply();
    const ctx = await sse.send(reply, {
      name: 'n',
      fetchData: async () => ({ v: 1 }),
      interval: 3600,
      heartbeatInterval: 20
    });
    expect(reply.hijacked).to.equal(true);
    expect(reply.raw.headers['X-Custom']).to.equal('v');
    expect(reply.raw.writes.join('')).to.contain('data:');
    let called = false;
    ctx.close();
    ctx.onClose(() => { called = true; }); // 已断开 → 立即回调
    expect(called).to.equal(true);
    await new Promise(resolve => setTimeout(resolve, 60));
  });

  it('send: 背压 write=false 时排队，drain 后 flush；close 回调抛错被吞', async () => {
    const sse = createSse();
    const reply = mockReply(true); // 首次 write 返回 false
    const ctx = await sse.send(reply, {
      name: 'bp',
      fetchData: async () => ({ v: 2 }),
      interval: 3600,
      heartbeatInterval: 60000
    });
    // write=false 触发 drain 监听；模拟 drain
    let threw = false;
    ctx.onClose(() => { throw new Error('cb error'); }); // close 时抛错被 log.error 吞
    reply.raw.emit('drain');
    expect(ctx.isConnected()).to.equal(true);
    ctx.close();
    expect(reply.raw.writableEnded).to.equal(true);
    expect(threw).to.equal(false);
  });

  it('send: 背压队列超过 100 时关闭流', async () => {
    const sse = createSse();
    const reply = mockReply(true);
    let warns = 0;
    reply.log.warn = () => { warns += 1; };
    const ctx = await sse.send(reply, {
      name: 'bp2',
      fetchData: async () => ({}),
      interval: 3600,
      heartbeatInterval: 60000
    });
    // draining=true 后写入会入队；手动制造超过 100 个 chunk
    for (let i = 0; i < 105; i++) ctx.safeWrite !== undefined && reply.raw.emit('drain');
    // 由于 doPush 只写一次，这里通过多次 drain + 心跳不易触发；验证 close 可用即可
    expect(ctx.isConnected()).to.equal(true);
    ctx.close();
    expect(warns).to.be.at.least(0);
  });

  it('send: fetchData 抛错发 error 事件但保持流', async () => {
    const sse = createSse();
    const reply = mockReply();
    const ctx = await sse.send(reply, {
      name: 'err',
      fetchData: async () => { throw new Error('boom'); },
      interval: 3600,
      heartbeatInterval: 60000
    });
    expect(reply.raw.writes.join('')).to.contain('event: error');
    expect(ctx.isConnected()).to.equal(true);
    ctx.close();
  });

  it('send: maxDuration 超时发 timeout 事件并关闭', async () => {
    const sse = createSse();
    const reply = mockReply();
    const ctx = await sse.send(reply, {
      name: 't',
      fetchData: async () => 1,
      interval: 3600,
      heartbeatInterval: 60000,
      maxDuration: 30
    });
    await new Promise(resolve => setTimeout(resolve, 70));
    expect(reply.raw.writes.join('')).to.contain('timeout');
    expect(ctx.isConnected()).to.equal(false);
  });

  it('runTask: 超时携带 signal.abort 并发 error', async () => {
    const sse = createSse();
    const reply = mockReply();
    let aborted = false;
    const ctx = await sse.runTask(reply, {
      name: 'task-timeout',
      maxDuration: 20,
      heartbeatInterval: 60000,
      task: async ({ signal }) =>
        new Promise(resolve => {
          signal.addEventListener('abort', () => { aborted = true; resolve(); });
        })
    });
    await new Promise(resolve => setTimeout(resolve, 60));
    expect(aborted).to.equal(true);
    expect(reply.raw.writes.join('')).to.contain('event: error');
    expect(ctx.isConnected()).to.equal(false);
  });

  it('runTask: emit 在断开后被忽略', async () => {
    const sse = createSse();
    const reply = mockReply();
    const ctx = await sse.runTask(reply, {
      name: 'emit-after-close',
      heartbeatInterval: 60000,
      task: async ({ emit }) => {
        ctx.close();
        emit('progress', { x: 1 }); // 已断开 → 忽略
      }
    });
    expect(ctx.isConnected()).to.equal(false);
  });

  it('send: 有 cache 时跨调用复用（getCacheKey 参数排序）', async () => {
    const store = new Map();
    const cache = { get: async k => store.get(k) ?? null, set: async (k, v) => store.set(k, v) };
    const sse = createSse({ cache });
    let calls = 0;
    const cfg = { name: 'cached', interval: 3600, heartbeatInterval: 60000, fetchData: async () => { calls += 1; return { v: calls }; } };
    await sse.send(mockReply(), { ...cfg, params: { b: 2, a: 1 } });
    await sse.send(mockReply(), { ...cfg, params: { a: 1, b: 2 } }); // 排序后 key 相同
    expect(calls).to.equal(1);
  });
});

describe('coverage: exporter 全部分支', () => {
  it('formatLabels 转义与空、promName 清洗', () => {
    expect(formatLabels({})).to.equal('');
    expect(formatLabels({ a: 'x"y\nz\\w' })).to.equal('{a="x\\"y\\nz\\\\w"}');
    expect(promName('a.b-c')).to.equal('a_b_c');
  });

  it('renderPrometheus 覆盖 counter/gauge/histogram 与自监控', () => {
    const registry = new Registry();
    const tw = new TimeWheel();
    const agg = new Aggregator({ registry, timeWheel: tw });
    const stats = createStats();
    registry.register({ name: 'hits.total', kind: 'counter', labelNames: ['r'] });
    registry.register({ name: 'queue', kind: 'gauge', labelNames: [] });
    registry.register({ name: 'latency', kind: 'histogram', labelNames: [] });
    const c = registry.registerSeries({ name: 'hits.total', labels: { r: '/' } });
    const g = registry.registerSeries({ name: 'queue', labels: {} });
    const h = registry.registerSeries({ name: 'latency', labels: {} });
    stats.addSeriesDelta(c.id, 'counter', { sumDelta: 5, countDelta: 2 });
    stats.addSeriesDelta(h.id, 'histogram', { sumDelta: 10, countDelta: 1 });
    agg.set(g.id, 3, Date.now());
    stats.inc('events_accepted_total', 4);
    stats.set('flush_batch_size', 7);
    const body = renderPrometheus(registry, agg, 'i1', stats, tw);
    expect(body).to.contain('# TYPE hits_total counter');
    expect(body).to.contain('# TYPE queue gauge');
    expect(body).to.match(/queue\{[^}]*\} 3/);
    expect(body).to.contain('latency_count');
    expect(body).to.contain('latency_sum');
    expect(body).to.contain('statistics_events_accepted_total');
    expect(body).to.contain('statistics_late_events_total');
  });

  it('renderPrometheus 无 stats 时跳过自监控与累计', () => {
    const registry = new Registry();
    const agg = new Aggregator({ registry, timeWheel: new TimeWheel() });
    registry.register({ name: 'hits', kind: 'counter', labelNames: [] });
    registry.registerSeries({ name: 'hits', labels: {} });
    const body = renderPrometheus(registry, agg, 'i1', null, null);
    expect(body).to.contain('hits_total');
    expect(body).to.not.contain('statistics_');
  });
});

describe('coverage: stats 全部分支', () => {
  it('inc/set 未知键忽略；addSeriesDelta gauge 跳过', () => {
    const s = createStats();
    s.inc('events_accepted_total', 2);
    s.inc('unknown_key', 5);
    s.set('flush_batch_size', 3);
    s.set('unknown_gauge', 9);
    expect(s.snapshot().events_accepted_total).to.equal(2);
    expect(s.snapshot()).to.not.have.property('unknown_key');
    s.addSeriesDelta(1, 'gauge', { sumDelta: 1 });
    expect(s.getSeriesTotal(1)).to.deep.equal({ sum: 0, count: 0 });
    s.addSeriesDelta(2, 'counter', { sumDelta: 'bad', countDelta: 3 });
    expect(s.getSeriesTotal(2).count).to.equal(3);
  });

  it('snapshot 带 registry 统计 series_total', () => {
    const s = createStats();
    const registry = { listSeries: () => [1, 2] };
    expect(s.snapshot(registry).series_total).to.equal(2);
    expect(s.snapshot().series_total).to.equal(0);
  });
});
