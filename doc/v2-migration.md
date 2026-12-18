# @kne/fastify-statistics 2.0 迁移与 SQL 回填 Runbook

## 破坏性变更（无兼容层）

| v1 | v2 |
|----|----|
| `services.collect({ channel, data })` | `register` → `ensureSeries`/`registerSeries` → `record`/`observe`/`set` |
| `query` / `queryFlat` / `queryTotals` | `query.current` / `rate` / `quantile` / `total` / `derived` |
| `period_stat.status_*` 当当前值 | `gauge` 或事实源 |
| `services.metrics.inc/set/observe` | 统一 API，`persistence: 'memory'` |
| 直查旧表 | 禁止 |

## 上线步骤

1. 消费方改完写入/查询（附录对照）。
2. 选定 **cutoverAt**。
3. 停写或切流，使 `[from, cutoverAt)` 不再有在线 `record`。
4. 跑业务 SQL 回填：

```js
await statistics.backfill.fromPages({
  mode: 'windows', // 或 'events'
  metric: 'interview.completed',
  level: '1h',
  from,
  to: cutoverAt,
  fetchPage: async ({ from, to, cursor, limit }) => { /* 业务 SQL */ },
  mapRow: row => ({
    labels: { projectId: row.project_id, scene: 'interview' },
    windowStart: row.window_start,
    atomicValues: { sum: row.cnt, count: row.cnt }
  }),
  rebuild: true
});
```

5. 放开在线 `record`（仅 cutoverAt 之后的事件时间）。
6. 观察：`/api/statistics/health` 与 `describe()`；关注 incomplete / degraded。

## Rollup 租约（全方言）

`rollup_lease` 表用 **CAS**（owner + expires_at）抢占，PostgreSQL / MySQL / SQLite 同一语义：未持有或已过期可抢；持有者可 renew；释放清空 owner。不依赖 DB advisory lock，也不把任何方言降级成「单进程默认持有」。

## 配置补齐

| 选项 | 说明 |
|------|------|
| `rulesPath` | 规则文件或目录（`.json` / `.yaml`） |
| `threadingModel: 'worker-exclusive'` | 模型 A：热路径进 Worker |
| `multiTenant: true` | 按 `namespace` 配额（`maxSeriesPerNamespace` / `maxMetricsPerNamespace`） |
| `enableHttpIngest` / `serviceMode` | 挂载 HTTP ingest |
| gauge `provider` | 按 metric 声明 `async ({ signal }) => ({ snapshotAt, values: [{ labels, value }] })`；超时 200ms、并发 4、失败熔断 30s；非法签名/结构 `E_PROVIDER_INVALID` |

## 水位线（rollup 进度）

| API | 说明 |
|-----|------|
| `getWatermark(level)` / `listWatermarks()` | 读 `next_window_start` |
| `setWatermark(level, ts, { force })` | 默认只允许前进；`force` 可回拨制造 lag |
| `getWatermarkLag()` | 各 level 相对墙钟的 lagMs |
| `advanceRollupFromWatermarks({ to, levels })` | 持有租约，从水位线追赶到已关闭窗并推进水位 |

S4 补偿与定时 rollup 均走 `advanceRollupFromWatermarks`。

## 禁止

- 回填区间与在线实例数据重叠（触发 `E_BACKFILL_OVERLAP`）
- 多实例共用同一 `walDir`
- 引擎内执行业务 SQL / 黑写统计表
