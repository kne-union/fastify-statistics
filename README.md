# fastify-statistics

### 描述

高性能 Fastify 统计引擎：seriesId 热路径、WAL、series 粒度 rollup、语义查询与业务 SQL 回填

### 关键词

fastify, fastify-plugin, statistics, time-series, wal, rollup, metrics

### 安装

```shell
npm i --save @kne/fastify-statistics
```

### 概述

#### 摘要（v2）

`@kne/fastify-statistics` 2.x：可加原子量、seriesId 热路径、本机 WAL、按 `instance_id` flush、lease 仅保护 rollup、语义查询与 `backfill.fromPages`。

详见 [v2-migration.md](./v2-migration.md) 与根 README。


### 示例

### API

#### API（v2）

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
| `query.current\|rate\|quantile\|total\|batch\|buckets\|derived` | 语义查询 |
| `describe` / `renderMetrics` / `getHealth` | 可发现性 / Prometheus 文本 / 健康检查 |
| `sse.send` / `sse.runTask` | SSE 数据流 / 长任务进度流（包内传输细节） |

Gauge provider 按 metric 在 `register()` 声明：`async ({ signal }) => ({ snapshotAt, values: [{ labels, value }] })`。非法签名或结构抛 `E_PROVIDER_INVALID`；`query.current()` 在过期时按护栏（超时 / 并发 / 熔断）一次性刷新全部维度，返回 `values`、`snapshotAt`、`stale`。

`query.rate()` 逐 series 计算速率后再跨 series 求和，`groupBy` 直接返回分组速率；分母只含 complete 窗口时长。`query.total()/quantile()` 对内存活跃窗口与存储行按窗口覆盖去重，跨级别回退不重复计数。

`query.batch(requests)` 一次性提交多个查询，整批校验后共享 series 匹配 / 内存快照 / 同级存储读取，结果按请求顺序返回。`query.buckets({ metric, from, to, level, labels, groupBy })` 一次读回指定级别（如 `1h`）的全部预聚合时间桶，按 `windowStart` 排序返回 `[{ windowStart, data, _count, completeness }]`；粗桶优先、细桶/内存补齐缺失段且不重复计数。长周期的小时/日分布应用 `buckets` 而不是拆成上千个窗口逐条 `total()`——后者会构造数万个请求对象（`1y` 约 3.5 万个）。

HTTP（默认前缀 `/api/statistics`）：`/describe`、`/metrics`、`/health`、`/query/*`、`/sse`（`sse.enabled` 时）。`/health` 暴露 `readiness/degraded/s5Armed/startup/stats`。

v1 的 `collect` / `periodStat` / channel API **已移除**。
