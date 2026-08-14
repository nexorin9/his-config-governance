"""HIS 配置治理管线五阶段实现。

## 源产品对照（spec.md → ## 开源对照 → 顺序治理管线）

源仓库 `SurveyActionServiceConnector` 把每个 survey action 抽象为独立
`start / disconnect` 生命周期;`SequentialSurveyPipeline` 顺序调用它们。

本模块五个 stage 类与源仓库接口形状对齐:

    s.setSurveyContext(...)
    s.start()
    s.disconnect()

每个 stage 暴露:

    .start()    # 初始化（注入依赖、加载规则等）
    .execute(item)  # 跑该阶段业务逻辑;失败抛 ConfigChangeException
    .disconnect()  # 释放资源

## 五阶段业务含义（spec.md → 工作闭环验收故事）

1. **ComplianceStage**:JSON Schema + 业务规则检查;失败 → REVOKED
2. **ImpactStage**:依赖图分析,统计受影响子系统计数
3. **DryRunStage**:试拉真实接口(此处为 stub_client)做 what-if
4. **ConfirmStage**:人工确认闸口;**AWAITING_CONFIRM 前一律不 apply**
5. **ApplyStage**:回写真实系统;幂等键 (qualified_name + event_id)

## 实现取舍

- **Task 5 是骨架版**:每个 stage 类有 start/execute/disconnect 接口 + execute
  能跑通 happy path;**深度规则 / 依赖图算法 / 退避重试在 Task 16-20 接入**。
- **fail-fast**:任一 stage.execute() 抛 ConfigChangeException,管线即停。
- **可注入**:每个 stage 类允许外部注入 callback(测试替身 + 未来真实对接)。
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Stage 基类（对齐 SurveyActionServiceConnector 接口形状）
# ---------------------------------------------------------------------------


class PipelineStage:
    """管线阶段抽象基类。

    子类必须实现 `execute(item)`;`start()` / `disconnect()` 由子类按需重写。

    不变量:
    - start() 必须先于 execute() 调用,否则抛 ConfigChangeException。
    - execute() 失败抛 ConfigChangeException(FFDC 五字段透传)。
    - disconnect() 可重入;失败仅记录不抛。
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self._started = False
        self._disconnected = False

    # ---- 生命周期 ----

    def start(self) -> None:
        """初始化阶段;Task 5 默认 no-op,子类可重写加载规则/连接客户端等。"""
        if self._started:
            return
        self._started = True
        _LOGGER.info("stage '%s' started", self.name)

    def disconnect(self) -> None:
        """释放资源;Task 5 默认 no-op。"""
        if self._disconnected:
            return
        self._disconnected = True
        _LOGGER.info("stage '%s' disconnected", self.name)

    def _ensure_started(self) -> None:
        if not self._started:
            raise ConfigChangeException(
                action=f"execute stage '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"stage": self.name, "reason": "not_started"},
            )

    # ---- 业务逻辑(子类实现) ----

    def execute(self, item: ConfigItem) -> None:
        """跑该阶段业务逻辑;失败抛 ConfigChangeException。"""
        raise NotImplementedError


# ---------------------------------------------------------------------------
# 1. ComplianceStage —— 合规校验
# ---------------------------------------------------------------------------


class ComplianceStage(PipelineStage):
    """合规校验阶段 —— JSON Schema + 业务规则检查。

    Task 5 骨架版:接收外部注入的 `rule_check` 回调;若未注入,默认
    通过(空规则集)。Task 16 接入 YAML 规则包与 JSON Schema validator。
    """

    def __init__(
        self,
        rule_check: Optional[Callable[[ConfigItem], List["ComplianceFinding"]]] = None,
    ) -> None:
        super().__init__(name="compliance")
        self._rule_check = rule_check
        self.findings: List[ComplianceFinding] = []
        self.last_severity: Optional[str] = None

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()
        self.findings = []
        if self._rule_check is None:
            # 骨架版:无规则集视为全部 OK
            self.last_severity = Severity.INFO.value
            _LOGGER.info(
                "compliance stage on %s: no rules configured (skeleton)",
                item.qualified_name,
            )
            return

        findings = self._rule_check(item)
        self.findings = list(findings)
        if not findings:
            self.last_severity = Severity.INFO.value
            return
        # 取最高 severity
        order = [Severity.INFO, Severity.WARN, Severity.ERROR, Severity.BLOCKER]
        worst = Severity.INFO
        for f in findings:
            if order.index(f.severity) > order.index(worst):
                worst = f.severity
        self.last_severity = worst.value
        if worst == Severity.BLOCKER:
            raise ConfigChangeException(
                action=f"compliance stage on {item.kind.value} item",
                code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
                properties={
                    "qualified_name": item.qualified_name,
                    "kind": item.kind.value,
                    "findings": [f.to_dict() for f in findings],
                },
            )


@dataclass(frozen=True)
class ComplianceFinding:
    """合规校验 finding —— 规则命中的最小单元。"""

    code: str
    severity: Severity
    message: str
    field: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity.value,
            "message": self.message,
            "field": self.field,
        }


# ---------------------------------------------------------------------------
# 2. ImpactStage —— 影响面分析
# ---------------------------------------------------------------------------


class ImpactStage(PipelineStage):
    """影响面分析阶段 —— 依赖图算法 + 受影响子系统计数。

    Task 5 骨架版:接收外部 `impact_analyzer` 回调,默认返回空 summary。
    Task 17 接入 NetworkX / 自实现 BFS/DFS + 拓扑排序 + 循环依赖检测。
    """

    def __init__(
        self,
        impact_analyzer: Optional[Callable[[ConfigItem], Dict[str, Any]]] = None,
    ) -> None:
        super().__init__(name="impact")
        self._impact_analyzer = impact_analyzer
        self.last_summary: Optional[Dict[str, Any]] = None

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()
        if self._impact_analyzer is None:
            self.last_summary = {
                "affected_items": [],
                "affected_count_medical_orders": 0,
                "affected_count_charge_items": 0,
                "affected_count_insurance_uploads": 0,
                "note": "no analyzer configured (skeleton)",
            }
            _LOGGER.info(
                "impact stage on %s: no analyzer configured (skeleton)",
                item.qualified_name,
            )
            return

        try:
            summary = self._impact_analyzer(item)
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action=f"impact stage on {item.kind.value} item",
                code=ErrorCode.IMPACT_GRAPH_BUILD_FAILED,
                properties={"qualified_name": item.qualified_name},
                caused_by=exc,
            ) from exc

        # 循环依赖由 impact_analyzer 内部检测,失败时抛
        # IMPACT_CYCLE_DETECTED
        self.last_summary = summary


# ---------------------------------------------------------------------------
# 3. DryRunStage —— 对账模拟
# ---------------------------------------------------------------------------


@dataclass
class DryRunResult:
    """对账模拟结果。"""

    qualified_name: str
    event_id: str
    simulated_response: Dict[str, Any]
    diff_summary: Dict[str, Any] = field(default_factory=dict)
    rollback_plan: List[str] = field(default_factory=list)
    success: bool = True
    failure_reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "event_id": self.event_id,
            "simulated_response": self.simulated_response,
            "diff_summary": self.diff_summary,
            "rollback_plan": list(self.rollback_plan),
            "success": self.success,
            "failure_reason": self.failure_reason,
        }


class DryRunStage(PipelineStage):
    """对账模拟阶段 —— 试拉真实接口(此处为 stub_client)做 what-if。

    Task 5 骨架版:接收外部 `simulator` 回调,默认返回空 DryRunResult。
    Task 18 接入 stub_client + diff_summary 生成 + rollback_plan 草稿 + 幂等保证。
    """

    def __init__(
        self,
        simulator: Optional[Callable[[ConfigItem], DryRunResult]] = None,
        event_id: Optional[str] = None,
    ) -> None:
        super().__init__(name="dryrun")
        self._simulator = simulator
        self._event_id = event_id
        self.last_result: Optional[Dict[str, Any]] = None

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()
        eid = self._event_id or str(uuid.uuid4())
        if self._simulator is None:
            self.last_result = DryRunResult(
                qualified_name=item.qualified_name,
                event_id=eid,
                simulated_response={},
                diff_summary={"note": "no simulator configured (skeleton)"},
                rollback_plan=[],
            ).to_dict()
            _LOGGER.info(
                "dryrun stage on %s: no simulator configured (skeleton)",
                item.qualified_name,
            )
            return

        try:
            result = self._simulator(item)
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action=f"dryrun stage on {item.kind.value} item",
                code=ErrorCode.DRYRUN_FETCH_FAILED,
                properties={
                    "qualified_name": item.qualified_name,
                    "event_id": eid,
                },
                caused_by=exc,
            ) from exc
        # 覆盖 event_id(若 simulator 没给)
        if not result.event_id:
            result.event_id = eid
        if not result.success:
            raise ConfigChangeException(
                action=f"dryrun stage on {item.kind.value} item",
                code=ErrorCode.DRYRUN_DIFF_TOO_LARGE,
                properties={
                    "qualified_name": item.qualified_name,
                    "event_id": result.event_id,
                    "failure_reason": result.failure_reason,
                },
            )
        self.last_result = result.to_dict()


# ---------------------------------------------------------------------------
# 4. ConfirmStage —— 人工确认闸口
# ---------------------------------------------------------------------------


@dataclass
class ConfirmationToken:
    """人工确认 token 载体 —— 任务 19 进一步扩展(并发锁/超时等)。"""

    qualified_name: str
    event_id: str
    confirmed_by: str
    confirmed_at: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "event_id": self.event_id,
            "confirmed_by": self.confirmed_by,
            "confirmed_at": self.confirmed_at,
        }


class ConfirmStage(PipelineStage):
    """人工确认阶段 —— AWAITING_CONFIRM 闸口。

    关键不变量:
    - 状态不在 AWAITING_CONFIRM 时,execute() 抛 CONFIRM_NOT_PENDING。
    - 必须由人工(CLI/API)显式确认,管线不自动通过。
    - confirm 通过后才能进入 apply 阶段。
    """

    def __init__(self) -> None:
        super().__init__(name="confirm")
        self.last_token_id: Optional[str] = None

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()
        # AWAITING_CONFIRM 闸口 —— 由管线在调 confirm 前先 push state
        # 这里只校验 input item.state(若上游传 AWAITING_CONFIRM 之外的
        # 状态,抛 CONFIRM_NOT_PENDING)
        if item.state != ConfigState.AWAITING_CONFIRM:  # type: ignore[attr-defined]
            # 软校验:这里允许上层传 APPLIED 之外的任意 state,但仍要求
            # pipeline._run_sequential 先 push 到 AWAITING_CONFIRM
            # 实际"不通过"语义由 pipeline 编排层处理;此处仅在外部直调时拦截
            raise ConfigChangeException(
                action="confirm stage",
                code=ErrorCode.CONFIRM_NOT_PENDING,
                properties={
                    "qualified_name": item.qualified_name,
                    "current_state": item.state.value,  # type: ignore[attr-defined]
                    "expected": "AWAITING_CONFIRM",
                },
            )
        # Token 由外部 confirm API 注入(Task 19 接入);
        # 骨架版仅生成占位 token_id
        self.last_token_id = str(uuid.uuid4())


# 避免循环导入:此 import 在类定义之后
from his_config_governance.domain.state_machine import ConfigState  # noqa: E402


# ---------------------------------------------------------------------------
# 5. ApplyStage —— 回写
# ---------------------------------------------------------------------------


@dataclass
class ApplyResult:
    """回写结果载体。"""

    qualified_name: str
    event_id: str
    written_at: str
    retry_count: int = 0
    success: bool = True
    failure_reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "event_id": self.event_id,
            "written_at": self.written_at,
            "retry_count": self.retry_count,
            "success": self.success,
            "failure_reason": self.failure_reason,
        }


class ApplyStage(PipelineStage):
    """回写阶段 —— 写真实 HIS / 医保接口。

    Task 5 骨架版:接收外部 `applier` 回调,默认返回 success。
    Task 20 接入指数退避重试 + 幂等键 (qualified_name + event_id) +
    FailureReason 枚举。
    """

    def __init__(
        self,
        applier: Optional[Callable[[ConfigItem], ApplyResult]] = None,
    ) -> None:
        super().__init__(name="apply")
        self._applier = applier
        self.last_result: Optional[Dict[str, Any]] = None

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()
        # Apply 必须由 confirm 通过后才可触发 —— 此处由 pipeline 编排保证
        # (apply.execute 只在 confirm_callback 返回 True 之后被调)
        if self._applier is None:
            self.last_result = ApplyResult(
                qualified_name=item.qualified_name,
                event_id=str(uuid.uuid4()),
                written_at="1970-01-01T00:00:00Z",  # 骨架版占位
                retry_count=0,
                success=True,
            ).to_dict()
            _LOGGER.info(
                "apply stage on %s: no applier configured (skeleton)",
                item.qualified_name,
            )
            return

        try:
            result = self._applier(item)
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action=f"apply stage on {item.kind.value} item",
                code=ErrorCode.APPLY_NETWORK_ERROR,
                properties={"qualified_name": item.qualified_name},
                caused_by=exc,
            ) from exc

        if not result.success:
            raise ConfigChangeException(
                action=f"apply stage on {item.kind.value} item",
                code=ErrorCode.APPLY_RETRY_EXHAUSTED,
                properties={
                    "qualified_name": item.qualified_name,
                    "event_id": result.event_id,
                    "failure_reason": result.failure_reason,
                },
            )
        self.last_result = result.to_dict()


__all__ = [
    "PipelineStage",
    "ComplianceStage",
    "ComplianceFinding",
    "ImpactStage",
    "DryRunStage",
    "DryRunResult",
    "ConfirmStage",
    "ConfirmationToken",
    "ApplyStage",
    "ApplyResult",
]