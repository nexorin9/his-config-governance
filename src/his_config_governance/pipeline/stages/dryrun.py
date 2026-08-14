"""对账模拟阶段深度版 —— stub_client 试拉 + diff_summary + rollback_plan + 幂等。

## 源产品对照（spec.md → ## 开源对照 → 对账模拟引擎）

源仓库 `SurveyActionService` 的"对账试运行"机制：survey pipeline 在落库
之前先试拉目标资产 / 影子运行一次，把"真实系统对这一笔会怎么响应"打
包成结果回给上层，再决定是否推进。本模块把这个机制落到 `DryRunStage`：
试拉 stub_client → 字段级 diff → 自动生成回滚步骤草稿 → 幂等键
`(qualified_name + event_id)` 落 `dry_runs` 表。

## 模块拆解

| 组件                | 作用                                          |
| ------------------- | --------------------------------------------- |
| `DiffSummary`       | 字段级 diff 载体（changed / added / removed） |
| `RollbackStep`      | 单条回滚步骤（kind / target / instruction）   |
| `StubFetcher`       | Protocol 注入点（CSV / SQLite / fake 替身）   |
| `DiffCalculator`    | 字段级 diff 计算 + 大差异判定                 |
| `RollbackPlanner`   | 按 kind 出回滚步骤草稿                        |
| `DryRunResult`      | 完整 dry-run 结果（qualified_name + event_id）|
| `DryRunStage`       | 阶段类：拉 → diff → rollback → 落表 → 幂等     |

## 与 `pipeline/stages.py` 的关系

- 骨架版 `DryRunStage` 在 `stages_skeleton.py` —— 仅接外部 `simulator` 回调。
- **本模块** 提供**深度版** `DryRunStage` —— 自带 stub 拉取 + diff + rollback
  + 幂等保证；与骨架版同形 (start/execute/disconnect + last_result)。
- `pipeline/stages/__init__.py` 通过别名把本模块的 `DryRunStage` 覆盖到
  `pipeline` 命名空间。

## 异常与审计

- stub_client 拉取失败 / 接口不可用 → `ErrorCode.DRYRUN_FETCH_FAILED`。
- diff 过大（changed > 阈值） → `ErrorCode.DRYRUN_DIFF_TOO_LARGE`（WARN 默认
  不抛，仅入 diff_summary；若 `fail_on_large_diff=True` 抛 BLOCKER）。
- 幂等键命中第二次 → 命中**已存在**的 dry_run 直接返回（不抛异常）。
- 持久化失败 → `ErrorCode.AUDIT_WRITE_FAILED`（BLOCKER）经审计链路。
- **不污染真实系统**：dryrun 阶段**只读** stub_client/real_client，不写。
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Tuple,
)

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)

# 避免循环导入:从骨架子模块直接导入基类 + dataclass
from his_config_governance.pipeline.stages.stages_skeleton import (
    DryRunResult as _SkeletonDryRunResult,
    PipelineStage,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 替身 / 真实客户端的 Protocol 注入点
# ---------------------------------------------------------------------------


class StubFetcher(Protocol):
    """试拉替身客户端 Protocol。

    实现方:CSV / SQLite / fake / 真实客户端 shape 之一。
    返回值:契约字段 dict;若目标不存在 → None(由调用方处理)。
    """

    def fetch_price_item(self, item_code: str) -> Optional[Dict[str, Any]]: ...

    def fetch_mapping_item(self, his_code: str) -> Optional[Dict[str, Any]]: ...

    def verify_interface(self, interface_id: str) -> Optional[Dict[str, Any]]: ...


# ---------------------------------------------------------------------------
# 字段级 diff 载体
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FieldDiff:
    """单条字段 diff —— (path, before, after, severity)。

    `severity` 用 `Severity` 枚举:INFO 表示无害变化,WARN 表示需复核,
    ERROR 表示不一致。
    """

    path: str
    before: Any
    after: Any
    severity: Severity = Severity.INFO

    def to_dict(self) -> Dict[str, Any]:
        return {
            "path": self.path,
            "before": self.before,
            "after": self.after,
            "severity": self.severity.value,
        }


@dataclass
class DiffSummary:
    """字段级 diff 汇总。

    Attributes:
        changed: 字段名 → (before, after) 的差异。
        added: 仅在目标(after / 替身响应)出现,本地没有的字段。
        removed: 仅在本地(before)出现,目标没有的字段。
        diffs: 完整 FieldDiff 列表(按 path 字典序)。
        change_count: 变化字段总数(= len(changed) + len(added) + len(removed))。
    """

    changed: Dict[str, Tuple[Any, Any]] = field(default_factory=dict)
    added: Dict[str, Any] = field(default_factory=dict)
    removed: Dict[str, Any] = field(default_factory=dict)
    diffs: List[FieldDiff] = field(default_factory=list)

    @property
    def change_count(self) -> int:
        return len(self.changed) + len(self.added) + len(self.removed)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "changed": {k: {"before": v[0], "after": v[1]} for k, v in self.changed.items()},
            "added": dict(self.added),
            "removed": dict(self.removed),
            "change_count": self.change_count,
            "diffs": [d.to_dict() for d in self.diffs],
        }


# ---------------------------------------------------------------------------
# 回滚计划
# ---------------------------------------------------------------------------


class RollbackKind(str, Enum):
    """回滚步骤种类 —— 与 audit 兼容枚举。"""

    RESTORE_FROM_BACKUP = "RESTORE_FROM_BACKUP"
    REVERT_TO_PREVIOUS = "REVERT_TO_PREVIOUS"
    DISABLE_NEW_ITEM = "DISABLE_NEW_ITEM"
    RECREATE_DELETED_ITEM = "RECREATE_DELETED_ITEM"
    RECONFIRM_REVIEW = "RECONFIRM_REVIEW"
    MANUAL_INTERVENTION = "MANUAL_INTERVENTION"


@dataclass(frozen=True)
class RollbackStep:
    """单条回滚步骤。

    Attributes:
        kind: 步骤类型。
        target: 目标 qualified_name 或字段路径。
        instruction: 人可读的操作说明。
    """

    kind: RollbackKind
    target: str
    instruction: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "kind": self.kind.value,
            "target": self.target,
            "instruction": self.instruction,
        }


@dataclass
class RollbackPlan:
    """回滚步骤集合。"""

    steps: List[RollbackStep] = field(default_factory=list)

    @property
    def is_empty(self) -> bool:
        return not self.steps

    def to_list(self) -> List[Dict[str, Any]]:
        return [s.to_dict() for s in self.steps]

    def to_text(self) -> str:
        """回滚步骤草稿 —— 报告导出 / 落 TEXT 字段用。"""
        if self.is_empty:
            return ""
        return "\n".join(
            f"[{i + 1}] {s.kind.value} {s.target}: {s.instruction}"
            for i, s in enumerate(self.steps)
        )


# ---------------------------------------------------------------------------
# Diff 计算器
# ---------------------------------------------------------------------------


class DiffCalculator:
    """字段级 diff 计算 —— 浅层(单层 dict);不为嵌套 dict 做递归。

    算法:
    - **changed**:`before[k] != after[k]` 且 k 双方都存在。
    - **added**:`k not in before` 但在 `after` 内。
    - **removed**:`k not in after` 但在 `before` 内。
    - **severity**:changed 数字/字符串不同 → WARN;added/removed → INFO。
    """

    def __init__(
        self,
        *,
        ignore_keys: Optional[Iterable[str]] = None,
        numeric_tolerance: float = 0.0,
    ) -> None:
        self._ignore_keys = frozenset(ignore_keys or ())
        self._numeric_tolerance = float(numeric_tolerance)

    def diff(
        self,
        before: Mapping[str, Any],
        after: Mapping[str, Any],
    ) -> DiffSummary:
        """计算 before vs after 的字段级 diff。

        Args:
            before: 本地 ConfigItem.payload(将要写入的值)。
            after: 目标系统当前值(stub_client.fetch_* 返回值)。

        Returns:
            DiffSummary:含 changed / added / removed / diffs。
        """
        changed: Dict[str, Tuple[Any, Any]] = {}
        added: Dict[str, Any] = {}
        removed: Dict[str, Any] = {}
        diffs: List[FieldDiff] = []

        all_keys = set(before) | set(after)
        for k in sorted(all_keys):
            if k in self._ignore_keys:
                continue
            in_before = k in before
            in_after = k in after
            if in_before and in_after:
                b, a = before[k], after[k]
                if self._values_differ(b, a):
                    severity = self._severity_for(k, b, a)
                    changed[k] = (b, a)
                    diffs.append(FieldDiff(k, b, a, severity))
            elif in_after and not in_before:
                added[k] = after[k]
                diffs.append(FieldDiff(k, None, after[k], Severity.INFO))
            elif in_before and not in_after:
                removed[k] = before[k]
                diffs.append(FieldDiff(k, before[k], None, Severity.INFO))

        return DiffSummary(
            changed=changed,
            added=added,
            removed=removed,
            diffs=diffs,
        )

    # ---- 内部 ----

    def _values_differ(self, a: Any, b: Any) -> bool:
        if a is None or b is None:
            return a != b
        if isinstance(a, bool) or isinstance(b, bool):
            return bool(a) != bool(b)
        if isinstance(a, (int, float)) and isinstance(b, (int, float)):
            return abs(float(a) - float(b)) > self._numeric_tolerance
        if isinstance(a, str) or isinstance(b, str):
            return str(a) != str(b)
        return a != b

    @staticmethod
    def _severity_for(path: str, before: Any, after: Any) -> Severity:
        # 关键字段(unit_price / insurance_code / schema_hash / endpoint) 不一致 → WARN
        critical = {
            "unit_price",
            "insurance_code",
            "insurance_name",
            "schema_hash",
            "endpoint",
            "effective_from",
            "effective_to",
        }
        for token in critical:
            if path == token or path.endswith(f".{token}"):
                return Severity.WARN
        return Severity.INFO


# ---------------------------------------------------------------------------
# 回滚计划生成器
# ---------------------------------------------------------------------------


class RollbackPlanner:
    """按 kind + diff_summary 草拟回滚步骤。

    设计原则:
    - **PRICE 改 unit_price** → 提示可恢复变更前价。
    - **PRICE 新增** → 提示禁用/删除新增项。
    - **PRICE 删除** → 提示重新创建或从备份恢复。
    - **MAPPING 改 insurance_code** → 提示恢复原对码 + 复核日期。
    - **INTERFACE 改 schema_hash** → 提示回滚 schema + 重新 verify。
    """

    def plan(
        self,
        item: ConfigItem,
        diff: DiffSummary,
    ) -> RollbackPlan:
        steps: List[RollbackStep] = []
        qn = item.qualified_name
        kind = item.kind

        if kind == HisConfigItemKind.PRICE:
            steps.extend(self._plan_price(qn, diff))
        elif kind == HisConfigItemKind.MAPPING:
            steps.extend(self._plan_mapping(qn, diff))
        elif kind == HisConfigItemKind.BUNDLE:
            steps.extend(self._plan_bundle(qn, diff))
        elif kind == HisConfigItemKind.INTERFACE:
            steps.extend(self._plan_interface(qn, diff))
        else:
            steps.append(
                RollbackStep(
                    kind=RollbackKind.MANUAL_INTERVENTION,
                    target=qn,
                    instruction="未知 kind;请人工评估回滚。",
                )
            )

        # 任一 diff → 都追加"复核评审日期"作为审计闭环(避免遗留陈旧数据)
        if diff.change_count > 0:
            steps.append(
                RollbackStep(
                    kind=RollbackKind.RECONFIRM_REVIEW,
                    target=qn,
                    instruction=f"复核 last_reviewed_at;距今超过 365 天应重审。",
                )
            )

        return RollbackPlan(steps=steps)

    # ---- 内部 ----

    @staticmethod
    def _plan_price(qn: str, diff: DiffSummary) -> List[RollbackStep]:
        out: List[RollbackStep] = []
        if "unit_price" in diff.changed or "unit_price" in diff.added:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.unit_price",
                    instruction="将 unit_price 改回变更前的值。",
                )
            )
        if "effective_to" in diff.removed or "effective_to" in diff.changed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.effective_to",
                    instruction="恢复 effective_to 字段;若变更需要长期生效请人工评估。",
                )
            )
        if diff.added and "item_code" in diff.added:
            out.append(
                RollbackStep(
                    kind=RollbackKind.DISABLE_NEW_ITEM,
                    target=qn,
                    instruction="新建价表项需在 HIS 端禁用并删除。",
                )
            )
        if diff.removed and "item_code" in diff.removed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.RECREATE_DELETED_ITEM,
                    target=qn,
                    instruction="恢复被删除的价表项;从备份或历史 export 导入。",
                )
            )
        if not out:
            out.append(
                RollbackStep(
                    kind=RollbackKind.RESTORE_FROM_BACKUP,
                    target=qn,
                    instruction="价表无关键字段变化,常规变更;若需回滚可从当日备份恢复。",
                )
            )
        return out

    @staticmethod
    def _plan_mapping(qn: str, diff: DiffSummary) -> List[RollbackStep]:
        out: List[RollbackStep] = []
        if "insurance_code" in diff.changed or "insurance_code" in diff.removed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.insurance_code",
                    instruction="恢复原医保对码;若已上报医保需走拒付申诉。",
                )
            )
        if "insurance_name" in diff.changed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.insurance_name",
                    instruction="恢复原医保名称。",
                )
            )
        if "last_reviewed_at" in diff.removed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.RECONFIRM_REVIEW,
                    target=f"{qn}.last_reviewed_at",
                    instruction="补齐 last_reviewed_at;距今 > 365 天需重新评审。",
                )
            )
        if not out:
            out.append(
                RollbackStep(
                    kind=RollbackKind.RESTORE_FROM_BACKUP,
                    target=qn,
                    instruction="对码变更;若需回滚可从当日备份恢复。",
                )
            )
        return out

    @staticmethod
    def _plan_bundle(qn: str, diff: DiffSummary) -> List[RollbackStep]:
        out: List[RollbackStep] = []
        if "items" in diff.changed or "items" in diff.added or "items" in diff.removed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.items",
                    instruction="恢复套餐 items 列表;核对每条 item_code。",
                )
            )
        if "bundle_price" in diff.changed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.bundle_price",
                    instruction="恢复 bundle_price;若已结算按退费流程处理。",
                )
            )
        if not out:
            out.append(
                RollbackStep(
                    kind=RollbackKind.RESTORE_FROM_BACKUP,
                    target=qn,
                    instruction="套餐变更;若需回滚可从当日备份恢复。",
                )
            )
        return out

    @staticmethod
    def _plan_interface(qn: str, diff: DiffSummary) -> List[RollbackStep]:
        out: List[RollbackStep] = []
        if "schema_hash" in diff.changed or "schema_hash" in diff.removed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.schema_hash",
                    instruction="恢复 schema_hash;消费方需重做 schema 校验。",
                )
            )
        if "endpoint" in diff.changed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.REVERT_TO_PREVIOUS,
                    target=f"{qn}.endpoint",
                    instruction="恢复 endpoint;通知所有调用方切换。",
                )
            )
        if "last_verified_at" in diff.removed:
            out.append(
                RollbackStep(
                    kind=RollbackKind.RECONFIRM_REVIEW,
                    target=f"{qn}.last_verified_at",
                    instruction="补齐 last_verified_at;接口未复核超过 90 天应停用。",
                )
            )
        if not out:
            out.append(
                RollbackStep(
                    kind=RollbackKind.RESTORE_FROM_BACKUP,
                    target=qn,
                    instruction="接口元数据变更;若需回滚可从当日备份恢复。",
                )
            )
        return out


# ---------------------------------------------------------------------------
# DryRunResult 深度版(与骨架版 dataclass 同名;通过 __init__.py 覆盖)
# ---------------------------------------------------------------------------


@dataclass
class DryRunResult:
    """对账模拟完整结果(深度版)。

    字段含义:
    - `qualified_name` / `event_id`:幂等键。
    - `simulated_response`:stub_client 拉到的目标系统当前值。
    - `diff_summary`:与本地 payload 的字段级 diff(序列化 dict)。
    - `rollback_plan`:回滚步骤草稿(序列化 list)。
    - `success`:是否成功(默认 True;大差异 + fail_on_large_diff=True 时置 False)。
    - `failure_reason`:失败原因字符串(若无失败 → None)。
    - `large_diff`:是否触发了大差异判定。
    - `cached`:True 表示从 dry_runs 表里命中已有结果(幂等键第二次调用)。
    - `created_at`:生成时间(UTC ISO8601)。
    """

    qualified_name: str
    event_id: str
    simulated_response: Dict[str, Any] = field(default_factory=dict)
    diff_summary: Dict[str, Any] = field(default_factory=dict)
    rollback_plan: List[Dict[str, Any]] = field(default_factory=list)
    success: bool = True
    failure_reason: Optional[str] = None
    large_diff: bool = False
    cached: bool = False
    created_at: str = ""

    def __post_init__(self) -> None:
        if not self.created_at:
            self.created_at = datetime.now(timezone.utc).isoformat()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "event_id": self.event_id,
            "simulated_response": dict(self.simulated_response),
            "diff_summary": dict(self.diff_summary),
            "rollback_plan": [dict(s) for s in self.rollback_plan],
            "success": self.success,
            "failure_reason": self.failure_reason,
            "large_diff": self.large_diff,
            "cached": self.cached,
            "created_at": self.created_at,
        }


# ---------------------------------------------------------------------------
# DryRunStage 深度版
# ---------------------------------------------------------------------------


class DryRunStage(PipelineStage):
    """对账模拟阶段深度版 —— stub_client 试拉 + diff + rollback + 幂等落表。

    与骨架版区别:
    - 骨架版接收外部 `simulator` 回调,默认返回空 DryRunResult。
    - 深度版自带 stub 拉取 + diff 计算 + rollback 草稿 + 幂等键落表。
    - 深度版返回**深度版** `DryRunResult`(含 cached / large_diff / created_at)。

    加载策略:
    - 默认 `fetcher=None` 时行为与骨架版完全一致(返回空 DryRunResult)。
    - 启用:`DryRunStage(fetcher=stub_backend, enable_stub=True)`。
    - 启用持久化:`DryRunStage(fetcher=stub_backend, enable_stub=True,
      persist=True, session_factory=get_session_factory())`。

    幂等性:
    - 同一 `(qualified_name, event_id)` 第二次调用直接返回已有 dry_run
      结果(从 dry_runs 表读,不重新拉取)。
    """

    def __init__(
        self,
        name: str = "dryrun",
        *,
        # ---- 深度版核心依赖 ----
        fetcher: Optional[StubFetcher] = None,
        diff_calculator: Optional[DiffCalculator] = None,
        rollback_planner: Optional[RollbackPlanner] = None,
        # ---- 兼容骨架版签名 (Task 5 旧调用) ----
        simulator: Optional[Callable[[ConfigItem], Any]] = None,
        event_id: Optional[str] = None,
        # ---- 深度校验开关 ----
        enable_stub: bool = False,
        enable_persist: bool = False,
        # ---- 大差异判定 ----
        large_diff_threshold: int = 5,
        fail_on_large_diff: bool = False,
        # ---- 持久化 session factory ----
        session_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        super().__init__(name=name)
        self._fetcher = fetcher
        self._diff_calculator = diff_calculator or DiffCalculator()
        self._rollback_planner = rollback_planner or RollbackPlanner()
        self._legacy_simulator = simulator
        self._default_event_id = event_id
        self._enable_stub = enable_stub or fetcher is not None
        self._enable_persist = enable_persist
        self._large_diff_threshold = max(0, int(large_diff_threshold))
        self._fail_on_large_diff = fail_on_large_diff
        self._session_factory = session_factory
        # 结果
        self.last_result: Optional[Dict[str, Any]] = None
        self.last_dry_run: Optional[DryRunResult] = None

    # ---- 生命周期 ----

    def start(self) -> None:
        if self._started and not self._disconnected:
            return
        # 深度版:支持 engine_host 的 disconnect → start 热重载语义
        # 重新 start() 时清空 disconnect 标记,允许后续 execute()
        self._started = True
        self._disconnected = False
        # 深度版:此处不做预热 —— stub 由调用方注入
        _LOGGER.info("dryrun stage '%s' started", self.name)

    def disconnect(self) -> None:
        if self._disconnected:
            return
        # 保留 last_result 供上层读;不强制清
        super().disconnect()
        # 深度版:重置 _started 标志,让 engine_host 的 refresh → start
        # 流程能正确重新 init 这个 stage(否则 pipeline.start() 会因
        # `if not stage._started` 跳过 start,导致 _disconnected 残留)
        self._started = False

    def _ensure_started(self) -> None:
        """深版额外校验 disconnect —— disconnect 后不允许 execute。"""
        if not self._started:
            raise ConfigChangeException(
                action=f"execute stage '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"stage": self.name, "reason": "not_started"},
            )
        if self._disconnected:
            raise ConfigChangeException(
                action=f"execute stage '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"stage": self.name, "reason": "already_disconnected"},
            )

    # ---- 业务逻辑 ----

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()

        # ---- 兼容骨架版:若外部注入 simulator 回调,走旧路径 ----
        if self._legacy_simulator is not None:
            try:
                result = self._legacy_simulator(item)
            except ConfigChangeException:
                raise
            except Exception as exc:
                raise ConfigChangeException(
                    action=f"dryrun stage on {item.kind.value} item",
                    code=ErrorCode.DRYRUN_FETCH_FAILED,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": self._default_event_id or _new_event_id(),
                    },
                    caused_by=exc,
                ) from exc
            if result is None:
                eid = self._default_event_id or _new_event_id()
                self.last_result = _SkeletonDryRunResult(
                    qualified_name=item.qualified_name,
                    event_id=eid,
                    simulated_response={},
                    diff_summary={"note": "no simulator configured (skeleton)"},
                    rollback_plan=[],
                ).to_dict()
            elif isinstance(result, (_SkeletonDryRunResult, DryRunResult)):
                # 骨架版 / 深版 DryRunResult:success=False → 抛 ConfigChangeException
                # 与原 stages_skeleton.DryRunStage 行为一致
                eid = (
                    getattr(result, "event_id", None)
                    or self._default_event_id
                    or _new_event_id()
                )
                if not getattr(result, "success", True):
                    raise ConfigChangeException(
                        action=f"dryrun stage on {item.kind.value} item",
                        code=ErrorCode.DRYRUN_DIFF_TOO_LARGE,
                        properties={
                            "qualified_name": item.qualified_name,
                            "event_id": eid,
                            "failure_reason": getattr(result, "failure_reason", None),
                        },
                    )
                self.last_result = (
                    result.to_dict()
                    if hasattr(result, "to_dict")
                    else dict(result)
                )
            elif isinstance(result, dict):
                # 兼容 dict 回调
                if result.get("success") is False:
                    raise ConfigChangeException(
                        action=f"dryrun stage on {item.kind.value} item",
                        code=ErrorCode.DRYRUN_DIFF_TOO_LARGE,
                        properties={
                            "qualified_name": item.qualified_name,
                            "event_id": result.get(
                                "event_id", self._default_event_id or _new_event_id()
                            ),
                            "failure_reason": result.get("failure_reason"),
                        },
                    )
                self.last_result = result
            else:
                # 未知类型 → 转成 dict 落 last_result
                self.last_result = {
                    "qualified_name": item.qualified_name,
                    "event_id": self._default_event_id or _new_event_id(),
                    "note": "simulator returned unknown type",
                    "raw_type": type(result).__name__,
                }
            return

        # ---- 1. 准备 event_id + 幂等键 ----
        eid = self._default_event_id or _new_event_id()
        qn = item.qualified_name

        # ---- 2. 幂等键命中检查(若启用持久化) ----
        if self._enable_persist and self._session_factory is not None:
            existing = self._load_existing(qn, eid)
            if existing is not None:
                # 命中已有 → 标记 cached,不再调 fetcher / 算 diff
                existing.cached = True
                self.last_dry_run = existing
                self.last_result = existing.to_dict()
                _LOGGER.info(
                    "dryrun stage on %s: hit existing dry_run (event_id=%s)",
                    qn,
                    eid,
                )
                return

        # ---- 3. 试拉 stub_client ----
        simulated = self._fetch_simulated(item)
        if simulated is None:
            # 接口不可用 / 目标不存在 —— 默认 WARN(不阻塞),但入 failure_reason
            _LOGGER.info(
                "dryrun stage on %s: target not found (kind=%s); degraded path",
                qn,
                item.kind.value,
            )
            simulated = {}

        # ---- 4. 计算字段级 diff ----
        # 用 item.payload 视为"将要写入的目标",simulated 视为"目标系统当前值"
        diff = self._diff_calculator.diff(
            before=dict(simulated or {}),
            after=dict(item.payload or {}),
        )
        large_diff = diff.change_count > self._large_diff_threshold
        if large_diff and self._fail_on_large_diff:
            raise ConfigChangeException(
                action=f"dryrun stage on {item.kind.value} item",
                code=ErrorCode.DRYRUN_DIFF_TOO_LARGE,
                properties={
                    "qualified_name": qn,
                    "event_id": eid,
                    "change_count": diff.change_count,
                    "threshold": self._large_diff_threshold,
                    "diff_summary": diff.to_dict(),
                },
            )

        # ---- 5. 草拟回滚计划 ----
        plan = self._rollback_planner.plan(item, diff)
        success = True
        failure_reason: Optional[str] = None
        if large_diff:
            success = False
            failure_reason = (
                f"diff 过大: change_count={diff.change_count} "
                f"threshold={self._large_diff_threshold}"
            )

        # ---- 6. 装入 DryRunResult(深度版) ----
        result = DryRunResult(
            qualified_name=qn,
            event_id=eid,
            simulated_response=dict(simulated or {}),
            diff_summary=diff.to_dict(),
            rollback_plan=plan.to_list(),
            success=success,
            failure_reason=failure_reason,
            large_diff=large_diff,
            cached=False,
        )

        # ---- 7. 持久化到 dry_runs 表(若启用) ----
        if self._enable_persist and self._session_factory is not None:
            self._persist(result, item)

        self.last_dry_run = result
        self.last_result = result.to_dict()
        _LOGGER.info(
            "dryrun stage on %s: simulated=%s diff_count=%d large=%s",
            qn,
            "hit" if simulated else "miss",
            diff.change_count,
            large_diff,
        )

    # ---- 内部:试拉 ----

    def _fetch_simulated(self, item: ConfigItem) -> Optional[Dict[str, Any]]:
        if not self._enable_stub or self._fetcher is None:
            return None
        kind = item.kind
        # 优先级:用 item.payload['item_code'] / 'his_code' / 'interface_id'
        # 三种 kind 的 key 各自不同 —— 各自查自己
        try:
            if kind == HisConfigItemKind.PRICE:
                code = item.payload.get("item_code") or item.qualified_name
                return self._fetcher.fetch_price_item(str(code))
            if kind == HisConfigItemKind.MAPPING:
                code = item.payload.get("his_code") or item.qualified_name
                return self._fetcher.fetch_mapping_item(str(code))
            if kind == HisConfigItemKind.INTERFACE:
                code = item.payload.get("interface_id") or item.qualified_name
                return self._fetcher.verify_interface(str(code))
            if kind == HisConfigItemKind.BUNDLE:
                # BUNDLE 在 stub 里没有专门 fetch —— 用 qualified_name 试拉
                code = item.payload.get("bundle_code") or item.qualified_name
                return self._fetcher.fetch_price_item(str(code))
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action=f"dryrun stage on {item.kind.value} item",
                code=ErrorCode.DRYRUN_FETCH_FAILED,
                properties={
                    "qualified_name": item.qualified_name,
                    "kind": kind.value,
                },
                caused_by=exc,
            ) from exc
        return None

    # ---- 内部:持久化 ----

    def _persist(self, result: DryRunResult, item: ConfigItem) -> None:
        """把 DryRunResult 落 dry_runs 表(幂等键 (qn, event_id))。

        异常时升 ConfigChangeException(便于上层审计链捕获)。
        """
        if self._session_factory is None:
            return
        from his_config_governance.persistence.models import DryRunORM

        try:
            session = self._session_factory()
            try:
                # 二次幂等检查(避免在并发场景下双写)
                existing = (
                    session.query(DryRunORM)
                    .filter_by(qualified_name=result.qualified_name, event_id=result.event_id)
                    .one_or_none()
                )
                if existing is not None:
                    _LOGGER.info(
                        "dryrun persist: hit existing (qn=%s, event_id=%s)",
                        result.qualified_name,
                        result.event_id,
                    )
                    return
                row = DryRunORM(
                    qualified_name=result.qualified_name,
                    event_id=result.event_id,
                    simulated_response=result.simulated_response,
                    diff_summary=result.diff_summary,
                    rollback_plan=json.dumps(
                        result.rollback_plan, ensure_ascii=False
                    ),
                )
                session.add(row)
                session.commit()
            except Exception:
                session.rollback()
                raise
            finally:
                session.close()
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action="persist dryrun result",
                code=ErrorCode.AUDIT_WRITE_FAILED,
                properties={
                    "qualified_name": result.qualified_name,
                    "event_id": result.event_id,
                    "table": "dry_runs",
                },
                caused_by=exc,
            ) from exc

    def _load_existing(self, qn: str, eid: str) -> Optional[DryRunResult]:
        """从 dry_runs 表读已存在的 (qn, event_id) 结果。"""
        if self._session_factory is None:
            return None
        from his_config_governance.persistence.models import DryRunORM

        try:
            session = self._session_factory()
            try:
                row = (
                    session.query(DryRunORM)
                    .filter_by(qualified_name=qn, event_id=eid)
                    .one_or_none()
                )
                if row is None:
                    return None
                try:
                    rollback_plan = json.loads(row.rollback_plan) if row.rollback_plan else []
                except (json.JSONDecodeError, TypeError):
                    rollback_plan = []
                return DryRunResult(
                    qualified_name=row.qualified_name,
                    event_id=row.event_id,
                    simulated_response=dict(row.simulated_response or {}),
                    diff_summary=dict(row.diff_summary or {}),
                    rollback_plan=list(rollback_plan),
                    success=True,
                    failure_reason=None,
                    large_diff=False,
                    cached=True,
                    created_at=row.created_at.isoformat() if row.created_at else "",
                )
            finally:
                session.close()
        except Exception as exc:
            # 读失败不抛(避免阻塞管线);仅记录日志,继续跑新 dry_run
            _LOGGER.warning(
                "dryrun stage load_existing failed: qn=%s event_id=%s err=%s",
                qn,
                eid,
                exc,
            )
            return None


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _new_event_id() -> str:
    import uuid

    return str(uuid.uuid4())


__all__ = [
    # 结果载体
    "DryRunResult",
    "DiffSummary",
    "FieldDiff",
    "RollbackPlan",
    "RollbackStep",
    "RollbackKind",
    # 计算 / 计划
    "DiffCalculator",
    "RollbackPlanner",
    # 协议
    "StubFetcher",
    # 阶段
    "DryRunStage",
]
