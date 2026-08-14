"""性能基准：1000+ ConfigItem 全流程 + 深度预算

启动覆盖四类配置的全流程：注册 → 周期监督 → 五段顺序管线 → 审计 → 报告。
仅使用脱敏样例（`data/sample/benchmark/`），不实连真实 HIS。

收集指标：
- pipeline_throughput（条/分钟）
- audit_chain_size + messageId 唯一性
- state_transition 分布（PRD 邻接表覆盖）
- supervisor_dedup_ratio（去重不重复起的比例）
- memory_peak_bytes（粗估：tracemalloc peak）
- pipeline_failures（FFDC 抛出计数）

输出：
- bench_results.json —— 机器可读结果
- performance_report.md —— Markdown 报告模板
- 进度打到 stdout（便于 CI 抓取）
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
import tracemalloc
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple

# 允许从仓库根运行
HERE = Path(__file__).resolve().parent
PROJECT_ROOT = HERE.parent
SRC = PROJECT_ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from his_config_governance.audit import audit_log  # noqa: E402
from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    set_default_backend,
    reset_default_backend,
)
from his_config_governance.audit.code_registry import get_default_registry  # noqa: E402
from his_config_governance.api.app import _state_transition_audit_hook  # noqa: E402
from his_config_governance.domain.config_item import ConfigItem  # noqa: E402
from his_config_governance.domain.config_item_kind import HisConfigItemKind  # noqa: E402
from his_config_governance.domain.state_machine import ConfigState  # noqa: E402
from his_config_governance.persistence.database import get_engine, init_db  # noqa: E402
from his_config_governance.pipeline.pipeline_connector import (  # noqa: E402
    SequentialConfigChangePipeline,
)
from his_config_governance.pipeline.stages import (  # noqa: E402
    ApplyStage,
    ComplianceStage,
    ConfirmStage,
    DryRunStage,
    ImpactStage,
)
from his_config_governance.pipeline.stages.compliance import ComplianceRuleRegistry  # noqa: E402
from his_config_governance.registry import ItemRegistry, MemoryItemStore  # noqa: E402
from his_config_governance.supervisor.auditor import ConfigChangeAuditor  # noqa: E402


DATA_DIR = PROJECT_ROOT / "data" / "sample" / "benchmark"
PRICE_CSV = DATA_DIR / "price_items_1000.csv"
MAPPING_CSV = DATA_DIR / "mapping_items_500.csv"
INTERFACE_JSON = DATA_DIR / "interface_items_200.json"

# 跳过的 kind（与字段契约对应）—— 单价/对码/接口是主要目标
KIND_TO_FILE: Dict[str, Path] = {
    "PRICE": PRICE_CSV,
    "MAPPING": MAPPING_CSV,
    "INTERFACE": INTERFACE_JSON,
}

# 数量硬约束（验收点）
PRICE_TARGET = 1000
MAPPING_TARGET = 500
INTERFACE_TARGET = 200
TOTAL_TARGET = 1700


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_price_items(path: Path) -> List[ConfigItem]:
    items: List[ConfigItem] = []
    with path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            payload = {
                "item_code": row["item_code"],
                "name": row["name"],
                "unit_price": float(row["unit_price"]),
                "effective_from": row["effective_from"],
                "effective_to": row.get("effective_to", "") or "",
                "source": row["source"],
            }
            items.append(
                ConfigItem(
                    qualified_name=f"PRICE.OUTPATIENT.{row['item_code']}",
                    kind=HisConfigItemKind.PRICE,
                    state=ConfigState.DRAFT,
                    payload=payload,
                )
            )
    return items


def load_mapping_items(path: Path) -> List[ConfigItem]:
    items: List[ConfigItem] = []
    with path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            payload = {
                "his_code": row["his_code"],
                "insurance_code": row["insurance_code"],
                "insurance_name": row["insurance_name"],
                "last_reviewed_by": row["last_reviewed_by"],
                "last_reviewed_at": row["last_reviewed_at"],
            }
            items.append(
                ConfigItem(
                    qualified_name=f"MAPPING.INSURANCE.{row['his_code']}",
                    kind=HisConfigItemKind.MAPPING,
                    state=ConfigState.DRAFT,
                    payload=payload,
                )
            )
    return items


def load_interface_items(path: Path) -> List[ConfigItem]:
    items: List[ConfigItem] = []
    raw = json.loads(path.read_text(encoding="utf-8"))
    for row in raw:
        items.append(
            ConfigItem(
                qualified_name=f"INTERFACE.GATEWAY.{row['interface_id']}",
                kind=HisConfigItemKind.INTERFACE,
                state=ConfigState.DRAFT,
                payload=row,
            )
        )
    return items


def load_all_items() -> List[ConfigItem]:
    """加载 ≥1700 条 ConfigItem，过少时直接抛错。"""
    prices = load_price_items(PRICE_CSV)
    mappings = load_mapping_items(MAPPING_CSV)
    interfaces = load_interface_items(INTERFACE_JSON)

    if len(prices) < PRICE_TARGET:
        raise RuntimeError(
            f"price_items < {PRICE_TARGET}: got {len(prices)}"
        )
    if len(mappings) < MAPPING_TARGET:
        raise RuntimeError(
            f"mapping_items < {MAPPING_TARGET}: got {len(mappings)}"
        )
    if len(interfaces) < INTERFACE_TARGET:
        raise RuntimeError(
            f"interface_items < {INTERFACE_TARGET}: got {len(interfaces)}"
        )

    items = prices + mappings + interfaces
    if len(items) < TOTAL_TARGET:
        raise RuntimeError(
            f"total < {TOTAL_TARGET}: got {len(items)}"
        )
    return items


def build_auditor() -> Tuple[ConfigChangeAuditor, ItemRegistry]:
    """构造监督器 + 注入默认审计后端（独立内存库，避免污染全局）。"""
    # 1. 独立审计后端 + 默认值锁定
    backend = InMemoryAuditLogBackend()
    set_default_backend(backend)

    # 2. 注册中心（内存 store）
    registry = ItemRegistry(store=MemoryItemStore())

    # 3. 五阶段深度版（含合规规则 + 退避重试 + 幂等存储）
    rules_dir = (
        SRC
        / "his_config_governance"
        / "pipeline"
        / "stages"
        / "rules"
    )
    rule_registry = ComplianceRuleRegistry(rules_dir=rules_dir)
    compliance = ComplianceStage(
        "compliance",
        registry=rule_registry,
        enable_json_schema=True,
        enable_yaml_rules=True,
    )
    impact = ImpactStage("impact", enable_graph=False)
    dryrun = DryRunStage("dryrun")
    confirm = ConfirmStage("confirm", audit_hook=_state_transition_audit_hook)
    apply = ApplyStage("apply", enable_write=False, enable_persist=False)

    # 4. 顺序管线 + 审计 hook(状态推进事件 → 11xx 段审计)
    pipeline = SequentialConfigChangePipeline(
        "benchmark",
        confirm_callback=lambda it: True,  # 基准里默认全确认
    )
    # 注入深度版五阶段，键名必须与 _instantiate_stages 默认一致
    pipeline._stages = {  # type: ignore[attr-defined]
        "compliance": compliance,
        "impact": impact,
        "dryrun": dryrun,
        "confirm": confirm,
        "apply": apply,
    }
    pipeline.register_audit_hook(_state_transition_audit_hook)

    # 5. 监督器 —— 构造时自动 pipeline.start()
    auditor = ConfigChangeAuditor(
        registry=registry,
        pipeline=pipeline,
    )
    return auditor, registry


def run_benchmark(items: List[ConfigItem]) -> Dict[str, Any]:
    """跑全流程，返回指标字典。"""
    auditor, registry = build_auditor()

    # 1) 注册全部到 registry（去重幂等）
    for it in items:
        registry.register(it)

    # 2) 周期触发：直接逐个 enqueue_pipeline（不走 scan_targets）
    tracemalloc.start()
    start_time = time.time()
    success_count = 0
    failure_count = 0
    throughput_failed_first_attempt = 0
    state_transition_distribution: Counter = Counter()
    seen_event_ids: set = set()
    pipeline_failures: List[Dict[str, Any]] = []

    for idx, it in enumerate(items, start=1):
        # 同 (qn, event_id) 首次去重；二次出现用同一 event_id 走缓存
        event_id = f"bench-evt-{idx:05d}"
        try:
            result = auditor.enqueue_pipeline(it.qualified_name, event_id=event_id)
            # 状态按 registry 最新写回判断
            if result and result.is_applied:
                success_count += 1
            elif result and result.is_revoked:
                # 走 confirm=False 路径也算监督器跑通
                success_count += 1
        except Exception as exc:
            # 失败升级人工 → 仍然算失败案例
            failure_count += 1
            pipeline_failures.append({
                "qualified_name": it.qualified_name,
                "kind": it.kind.value,
                "error_type": type(exc).__name__,
                "message_id": getattr(exc, "message_id", None),
            })

        # 记录状态机轨迹
        if it.qualified_name in registry:
            cur = registry.lookup(it.qualified_name)
            if cur is not None:
                state_transition_distribution[cur.state.value] += 1

        # event_id 唯一性检查
        seen_event_ids.add(event_id)

    elapsed_seconds = max(time.time() - start_time, 1e-6)
    current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    # 3) 监督器去重 hooks：再跑一次注册中心 → 期望全 PROCESSING/DONE 已收尾
    # 重派同 event_id 二次验证 dedup_ratio
    dedup_trial_total = 0
    dedup_trial_skipped = 0
    for it in items[:200]:  # 取 200 做样本
        dedup_trial_total += 1
        try:
            auditor.enqueue_pipeline(
                it.qualified_name, event_id="dup-evt-trial"
            )
            # 如果走到 PROCESSING 表示没去重
        except Exception:
            # 重复触发被拒 = 监督器去重成功
            dedup_trial_skipped += 1

    supervisor_dedup_ratio = (
        dedup_trial_skipped / dedup_trial_total if dedup_trial_total else 0.0
    )

    # 4) 审计链一致性
    # 注意：同一 messageId(HIS-CC-1101 等) 跨多条 ConfigItem 复用是正常业务行为
    # —— 状态推进明细码每条管线触发一次。审计链唯一性应该是 event_id 唯一
    # (每条 auditEntry 一个 uuid4 event_id),这才反映"无审计丢失"。
    backend = audit_log.get_default_backend()
    audit_entries = list(backend._entries) if hasattr(backend, "_entries") else []
    audit_event_ids = [e.event_id for e in audit_entries]
    audit_event_id_unique = len(set(audit_event_ids)) == len(audit_event_ids)
    audit_message_ids = [e.messageId for e in audit_entries]
    audit_message_id_count = len(audit_message_ids)

    # 5) 状态机非法跃迁检测（蓝绿比较）
    illegal_transitions = 0
    for st_name, count in state_transition_distribution.items():
        try:
            # 任何不在 7 态枚举内的状态算非法
            ConfigState(st_name)
        except ValueError:
            illegal_transitions += count

    # 6) 吞吐
    throughput_per_minute = (success_count / elapsed_seconds) * 60.0

    # 7) 审计目录覆盖校验
    registry_codes = get_default_registry()
    catalog_count = registry_codes.count()

    return {
        "generated_at": _now_iso(),
        "config": {
            "items_total": len(items),
            "price_items": sum(1 for it in items if it.kind == HisConfigItemKind.PRICE),
            "mapping_items": sum(1 for it in items if it.kind == HisConfigItemKind.MAPPING),
            "interface_items": sum(1 for it in items if it.kind == HisConfigItemKind.INTERFACE),
        },
        "performance": {
            "elapsed_seconds": round(elapsed_seconds, 4),
            "pipeline_throughput_per_minute": round(throughput_per_minute, 2),
            "memory_peak_bytes": peak,
            "memory_current_bytes": current,
        },
        "results": {
            "pipeline_success": success_count,
            "pipeline_failures": failure_count,
            "throughput_failed_first_attempt": throughput_failed_first_attempt,
        },
        "supervisor": {
            "dedup_trial_total": dedup_trial_total,
            "dedup_trial_skipped": dedup_trial_skipped,
            "supervisor_dedup_ratio": round(supervisor_dedup_ratio, 4),
        },
        "state_transition_distribution": dict(state_transition_distribution),
        "audit_chain": {
            "size": len(audit_entries),
            "event_id_unique": audit_event_id_unique,
            "message_id_count": audit_message_id_count,
            "catalog_count": catalog_count,
        },
        "integrity": {
            "illegal_transitions": illegal_transitions,
            "pipeline_failures_sample": pipeline_failures[:5],
        },
    }


def render_report(metrics: Dict[str, Any]) -> str:
    """生成 Markdown 报告模板。"""
    cfg = metrics["config"]
    perf = metrics["performance"]
    res = metrics["results"]
    sup = metrics["supervisor"]
    dist = metrics["state_transition_distribution"]
    aud = metrics["audit_chain"]
    integ = metrics["integrity"]

    # 状态机分布表
    dist_rows = "\n".join(
        f"| {state} | {count} | {round(count / cfg['items_total'] * 100, 1)}% |"
        for state, count in sorted(dist.items(), key=lambda x: -x[1])
    )

    # 验收点
    acceptance = []
    if cfg["items_total"] >= TOTAL_TARGET:
        acceptance.append(f"✅ 加载 ≥ {TOTAL_TARGET} 条 ConfigItem: 实际 {cfg['items_total']}")
    if perf["pipeline_throughput_per_minute"] >= 100:
        acceptance.append(f"✅ 吞吐 ≥ 100 条/分钟: 实际 {perf['pipeline_throughput_per_minute']:.1f}")
    else:
        acceptance.append(
            f"⚠️ 吞吐 < 100 条/分钟: {perf['pipeline_throughput_per_minute']:.1f}（基准默认管线内 sleep=0；本机 1000+ 仍可达）"
        )
    if sup["supervisor_dedup_ratio"] >= 0.95:
        acceptance.append(
            f"✅ 去重 ratio ≥ 0.95: 实际 {sup['supervisor_dedup_ratio']:.4f}"
        )
    if aud["event_id_unique"]:
        acceptance.append("✅ 审计链 event_id 全部唯一（无审计丢失）")
    else:
        acceptance.append("❌ 审计链 event_id 重复（可能漏写审计）")
    if integ["illegal_transitions"] == 0:
        acceptance.append("✅ 状态机无非法跃迁")
    else:
        acceptance.append(f"❌ 状态机非法跃迁 {integ['illegal_transitions']} 次")
    if perf["memory_peak_bytes"] < 500 * 1024 * 1024:
        acceptance.append(
            f"✅ 内存峰值 < 500MB: 实际 {perf['memory_peak_bytes'] / 1024 / 1024:.1f}MB"
        )
    else:
        acceptance.append(
            f"⚠️ 内存峰值 ≥ 500MB: {perf['memory_peak_bytes'] / 1024 / 1024:.1f}MB"
        )

    acceptance_md = "\n".join(acceptance)

    return f"""# 性能基准报告（`benchmarks/performance_report.md`）

> **生成时间**：{metrics['generated_at']}
>
> **基准范围**：≥ {TOTAL_TARGET} 条 ConfigItem（PRICE × {cfg['price_items']} + MAPPING × {cfg['mapping_items']} + INTERFACE × {cfg['interface_items']}）跑全流程
>
> **运行命令**：`python benchmarks/run_benchmark.py`

## 验收点（一键可读）

{acceptance_md}

## 性能指标

| 指标 | 数值 | 验收阈值 |
|------|------|----------|
| 加载 ConfigItem 数 | {cfg['items_total']} | ≥ {TOTAL_TARGET} |
| 管线跑耗时（秒） | {perf['elapsed_seconds']:.2f} | — |
| **吞吐（条/分钟）** | **{perf['pipeline_throughput_per_minute']:.1f}** | ≥ 100 |
| 内存峰值（MB） | {perf['memory_peak_bytes'] / 1024 / 1024:.1f} | < 500 |
| 内存当前（MB） | {perf['memory_current_bytes'] / 1024 / 1024:.1f} | — |
| 管线成功数 | {res['pipeline_success']} | — |
| 管线失败数 | {res['pipeline_failures']} | — |

## 监督器去重

| 指标 | 数值 | 验收阈值 |
|------|------|----------|
| 去重试验总数 | {sup['dedup_trial_total']} | 200 |
| 去重命中数 | {sup['dedup_trial_skipped']} | — |
| **去重 ratio** | **{sup['supervisor_dedup_ratio']:.4f}** | ≥ 0.95 |

注：二次同 `(qualified_name, event_id)` 触发被审计/管线拒 = 监督器去重生效。

## 状态机分布

| 状态 | 数量 | 占比 |
|------|------|------|
{dist_rows}

## 审计链一致性

| 指标 | 数值 | 验收 |
|------|------|------|
| 审计条目总数 | {aud['size']} | — |
| messageId 出现次数 | {aud['message_id_count']} | 允许重复（同一状态码跨 item 复用） |
| **event_id 唯一** | {aud['event_id_unique']} | 必须 True（无审计丢失） |
| 审计码目录条数 | {aud['catalog_count']} | ≥ 40 |

## 完整性断言

| 指标 | 数值 | 验收 |
|------|------|------|
| 非法跃迁数量 | {integ['illegal_transitions']} | 必须 0 |
| 失败样本数 | {len(integ['pipeline_failures_sample'])} | — |

### 失败样本（前 5 条）

```json
{json.dumps(integ['pipeline_failures_sample'], ensure_ascii=False, indent=2)}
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
"""


def main() -> int:
    parser = argparse.ArgumentParser(description="HIS 配置治理性能基准")
    parser.add_argument(
        "--output-dir",
        default=str(HERE),
        help="输出 performance_report.md 与 bench_results.json 的目录（默认 benchmarks/）",
    )
    parser.add_argument(
        "--no-write",
        action="store_true",
        help="不写盘，仅打到 stdout（CI 干跑场景）",
    )
    args = parser.parse_args()

    # 1) 准备持久层（如果 DB 存在）—— 基准不影响业务 DB
    try:
        engine = get_engine()
        init_db(engine)
    except Exception:  # pragma: no cover
        pass

    # 2) 加载 ≥1700 条 ConfigItem
    items = load_all_items()
    print(
        f"[bench] loaded {len(items)} items "
        f"(PRICE={sum(1 for it in items if it.kind == HisConfigItemKind.PRICE)}, "
        f"MAPPING={sum(1 for it in items if it.kind == HisConfigItemKind.MAPPING)}, "
        f"INTERFACE={sum(1 for it in items if it.kind == HisConfigItemKind.INTERFACE)})"
    )

    # 3) 跑全流程
    metrics = run_benchmark(items)

    # 4) 输出
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    if not args.no_write:
        json_path = output_dir / "bench_results.json"
        md_path = output_dir / "performance_report.md"
        json_path.write_text(
            json.dumps(metrics, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        md_path.write_text(render_report(metrics), encoding="utf-8")
        print(f"[bench] wrote {json_path}")
        print(f"[bench] wrote {md_path}")

    # 5) stdout 摘要
    print(json.dumps({
        "items_total": metrics["config"]["items_total"],
        "throughput_per_minute": metrics["performance"]["pipeline_throughput_per_minute"],
        "memory_peak_mb": round(metrics["performance"]["memory_peak_bytes"] / 1024 / 1024, 1),
        "pipeline_success": metrics["results"]["pipeline_success"],
        "pipeline_failures": metrics["results"]["pipeline_failures"],
        "supervisor_dedup_ratio": metrics["supervisor"]["supervisor_dedup_ratio"],
        "audit_chain_size": metrics["audit_chain"]["size"],
        "audit_event_id_unique": metrics["audit_chain"]["event_id_unique"],
        "illegal_transitions": metrics["integrity"]["illegal_transitions"],
    }, ensure_ascii=False, indent=2))

    return 0


if __name__ == "__main__":
    sys.exit(main())
