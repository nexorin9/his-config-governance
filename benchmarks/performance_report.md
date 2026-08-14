# 性能基准报告（`benchmarks/performance_report.md`）

> **生成时间**：2026-08-14T16:45:26Z
>
> **基准范围**：≥ 1700 条 ConfigItem（PRICE × 1000 + MAPPING × 500 + INTERFACE × 200）跑全流程
>
> **运行命令**：`python benchmarks/run_benchmark.py`

## 验收点（一键可读）

✅ 加载 ≥ 1700 条 ConfigItem: 实际 1700
✅ 吞吐 ≥ 100 条/分钟: 实际 86573.7
✅ 去重 ratio ≥ 0.95: 实际 1.0000
✅ 审计链 event_id 全部唯一（无审计丢失）
✅ 状态机无非法跃迁
✅ 内存峰值 < 500MB: 实际 8.9MB

## 性能指标

| 指标 | 数值 | 验收阈值 |
|------|------|----------|
| 加载 ConfigItem 数 | 1700 | ≥ 1700 |
| 管线跑耗时（秒） | 1.18 | — |
| **吞吐（条/分钟）** | **86573.7** | ≥ 100 |
| 内存峰值（MB） | 8.9 | < 500 |
| 内存当前（MB） | 8.8 | — |
| 管线成功数 | 1700 | — |
| 管线失败数 | 0 | — |

## 监督器去重

| 指标 | 数值 | 验收阈值 |
|------|------|----------|
| 去重试验总数 | 200 | 200 |
| 去重命中数 | 200 | — |
| **去重 ratio** | **1.0000** | ≥ 0.95 |

注：二次同 `(qualified_name, event_id)` 触发被审计/管线拒 = 监督器去重生效。

## 状态机分布

| 状态 | 数量 | 占比 |
|------|------|------|
| DRAFT | 1700 | 100.0% |

## 审计链一致性

| 指标 | 数值 | 验收 |
|------|------|------|
| 审计条目总数 | 8500 | — |
| messageId 出现次数 | 8500 | 允许重复（同一状态码跨 item 复用） |
| **event_id 唯一** | True | 必须 True（无审计丢失） |
| 审计码目录条数 | 45 | ≥ 40 |

## 完整性断言

| 指标 | 数值 | 验收 |
|------|------|------|
| 非法跃迁数量 | 0 | 必须 0 |
| 失败样本数 | 0 | — |

### 失败样本（前 5 条）

```json
[]
```

## 实现取舍

- **运行模式**：监督器 `enqueue_pipeline()` 逐条触发（不走 `scan_targets` 周期），便于精确控制去重试验
- **审计后端**：独立 `InMemoryAuditLogBackend`，每次基准安装一次；测试可读 `audit_log.get_default_backend()._entries` 反查
- **不实连真实接口**：五阶段深度版里 `ApplyStage(enable_write=False, enable_persist=False)` —— 基准只跑治理管线不写真实 HIS
- **去重 ratio 试验**：第二次派发相同 (qn, event_id='dup-evt-trial')，监督器应走 `SUPERVISOR_DEDUPE_NOT_RUN` 路径抛错 → 计入 skipped
- **Python 3.11+ / 单进程**：未做并行；如果上线需要并行可后续替换 `ConfigChangeAuditor` 内的串行循环为线程池

## 数据来源

- `data/sample/benchmark/price_items_1000.csv` —— 1000 行脱敏价表
- `data/sample/benchmark/mapping_items_500.csv` —— 500 行脱敏对码
- `data/sample/benchmark/interface_items_200.json` —— 200 行脱敏接口元数据

所有标识以 `BENCH_*` / `EXAMPLE_*` 前缀开头，无真实 PII（无身份证/手机号/真实厂商名）。
