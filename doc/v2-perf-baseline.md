# v2 Model B 性能基线（P0c）

校准前非合同承诺。本地微基准命令：

```bash
node benchmark/v2-write-bench.js
```

## 本机一次结果（参考，2026-12-15）

| 场景 | 实测 | 目标（定稿） |
|------|------|--------------|
| 主线程 `record(seriesId)` 纯内存（disableWal） | ~659 万 event/s（50 万次 / 76ms） | ≥ 10 万/s |
| 异步 WAL（泵环 + 批量写，10 万次） | ~65 万 event/s（155ms，ringDropped=0） | ≥ 5 万/s |
| 环形缓冲背压丢弃标 incomplete | 单测覆盖 | 必达 |

说明：环缓冲丢弃改为 O(1) 头指针，避免 critical 背压下 `Array#shift` 卡死（此前校准任务曾因此被 SIGTERM）。

背压：环形缓冲满时非 critical 丢弃并标记窗口 `incomplete`；critical 丢最旧腾出空间。
