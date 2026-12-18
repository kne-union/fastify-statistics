# API（v2）

本文档已随 **2.0.0** 重写入口说明。完整契约与迁移见：

- [v2-migration.md](./v2-migration.md)
- 仓库根 [README.md](../README.md)

门面：`fastify.statistics`（或 `options.name`）。

| 方法 | 说明 |
|------|------|
| `register` / `registerSeries` / `ensureSeries` | metric / series 契约 |
| `record` / `observe` / `set` | 热路径写入 |
| `replay` / `importWindows` / `rebuildRollup` | 冷路径 / 回填 |
| `backfill.fromPages` | 业务 SQL 分页回填编排 |
| `query.current\|rate\|quantile\|total\|derived` | 语义查询 |
| `describe` / `renderMetrics` / `getHealth` | 可发现性 / Prometheus 文本 / 健康检查 |
| `sse.send` / `sse.runTask` | SSE 数据流 / 长任务进度流（包内传输细节） |

Gauge provider 按 metric 在 `register()` 声明：`async ({ signal }) => ({ snapshotAt, values: [{ labels, value }] })`。非法签名或结构抛 `E_PROVIDER_INVALID`；`query.current()` 在过期时按护栏（超时 / 并发 / 熔断）一次性刷新全部维度，返回 `values`、`snapshotAt`、`stale`。

`query.rate()` 逐 series 计算速率后再跨 series 求和，`groupBy` 直接返回分组速率；分母只含 complete 窗口时长。`query.total()/quantile()` 对内存活跃窗口与存储行按窗口覆盖去重，跨级别回退不重复计数。

HTTP（默认前缀 `/api/statistics`）：`/describe`、`/metrics`、`/health`、`/query/*`、`/sse`（`sse.enabled` 时）。`/health` 暴露 `readiness/degraded/s5Armed/startup/stats`。

v1 的 `collect` / `periodStat` / channel API **已移除**。
