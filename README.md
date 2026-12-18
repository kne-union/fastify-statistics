# @kne/fastify-statistics

高性能 Fastify 统计引擎 **v2.0**（干净打断，无 v1 兼容层）。

## 特性

- `register` / `registerSeries` / `ensureSeries` + 热路径 `record` / `observe` / `set(seriesId)`
- 主线程嵌入（模型 B）+ 异步 WAL；崩溃最多丢约 1s，窗口标 `incomplete`
- Series 粒度 rollup（`1m → 5m → 1h → 1d → 1w → 1mo`），各实例 flush（`instance_id`），rollup 单写者租约
- 语义查询：`query.current|rate|quantile|total|derived`，返回 `stale/completeness/asOf`
- 业务 SQL 回填：`backfill.fromPages`（SQL 在回调内）+ `importWindows` + `rebuildRollup`

## 快速开始

```js
await fastify.register(require('@kne/fastify-sequelize'), { /* db */ });
await fastify.register(require('@kne/fastify-statistics'), {
  name: 'statistics',
  dbTableNamePrefix: 't_',
  walDir: './data/statistics-wal'
});

const statistics = fastify.statistics;
statistics.register({
  name: 'interview.completed',
  kind: 'counter',
  labelNames: ['projectId', 'scene']
});
const s = statistics.ensureSeries('interview.completed', {
  projectId: 'p-123',
  scene: 'interview'
});
statistics.record(s.id, 1, Date.now());

const total = await statistics.query.total({
  metric: 'interview.completed',
  from,
  to,
  labels: { scene: 'interview' }
});
```

### Gauge provider（当前状态统一入口）

当前状态可由引擎在读取时回源业务库，消费方只需调用 `query.current()`：

```js
statistics.register({
  name: 'task.waiting',
  kind: 'gauge',
  labelNames: ['type', 'runnerType'],
  staleness: '5m',
  providerSource: 'TaskModel',
  provider: async ({ signal }) => ({
    snapshotAt: Date.now(),
    values: [
      { labels: { type: 'interview', runnerType: 'ai' }, value: 12 }
    ]
  })
});
const current = await statistics.query.current({ metric: 'task.waiting' });
// current.values = [{ labels, value, ts, seriesKey }]，多维共享 snapshotAt
```

provider 只在 gauge 上合法，必须返回 `{ snapshotAt, values }`；超时 200ms、并发 4、失败熔断 30s，失败保留上次值并置 `stale=true`。

### SSE（包内一等能力）

```js
await statistics.sse.send(reply, {
  name: 'task.realtime',
  params: { type: 'interview' },
  fetchData: async params => ({
    waiting: await statistics.query.current({ metric: 'task.waiting', labels: params })
  }),
  interval: 5,
  heartbeatInterval: 30000,
  maxDuration: 1800000
});
```

也可开启内置路由：注册时传 `{ sse: { enabled: true } }`。

## 文档

- 迁移与 SQL 回填：[doc/v2-migration.md](doc/v2-migration.md)
- 性能基线：[doc/v2-perf-baseline.md](doc/v2-perf-baseline.md)

## 开发

```bash
npm test
npm run benchmark
```

## License

ISC
