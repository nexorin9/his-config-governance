"""pipeline.stages 子包 —— 五阶段深度版。

深度版的 `ComplianceStage` / `ImpactStage` / `DryRunStage` / `ConfirmStage` /
`ApplyStage` 由各自的深度模块提供 (`compliance.py` / `impact.py` / `dryrun.py` /
`confirm.py` / `apply.py`),自带 YAML 规则加载 + JSON Schema 校验 + 依赖图算法 +
拓扑排序 + 受影响子系统计数 + stub_client 试拉 + diff + rollback +
幂等 + 状态锁 + 并发互斥 + token 生命周期 + 退避重试 + 失败升级。骨架版五阶段
仍在 `pipeline/stages.py`(`stages_skeleton.py`),本模块优先覆盖深度版,以便
`pipeline.stages.ComplianceStage` / `pipeline.stages.ImpactStage` /
`pipeline.stages.DryRunStage` / `pipeline.stages.ConfirmStage` /
`pipeline.stages.ApplyStage` 都指向深度实现。

为了避免 `pipeline/stages.py`(骨架)与 `pipeline/stages/`(子包)同形,
本子包对外仅暴露深度版相关符号 + 子包内部需要的辅助类型。
"""

from __future__ import annotations

from his_config_governance.pipeline.stages.apply import (
    ApplyBackend,
    ApplyResult as _DeepApplyResult,
    ApplyStage as _DeepApplyStage,
    ApplyStore,
    FailureReason,
    InMemoryApplyStore,
    WriteResult,
    get_default_store,
    payload_hash,
    reset_default_store,
    set_default_store,
)
from his_config_governance.pipeline.stages.compliance import (
    ComplianceCheckOutcome,
    ComplianceRule,
    ComplianceRuleRegistry,
    ComplianceStage as _DeepComplianceStage,
    JsonSchemaValidator,
    SchemaValidationError,
)
from his_config_governance.pipeline.stages.confirm import (
    ApprovalBackend,
    ConfirmStage as _DeepConfirmStage,
    ConfirmationToken as _DeepConfirmationToken,
    InMemoryApprovalBackend,
    get_default_backend,
    reset_default_backend,
    set_default_backend,
)
from his_config_governance.pipeline.stages.dryrun import (
    DiffCalculator,
    DiffSummary,
    DryRunResult as _DeepDryRunResult,
    DryRunStage as _DeepDryRunStage,
    FieldDiff,
    RollbackKind,
    RollbackPlan,
    RollbackPlanner,
    RollbackStep,
    StubFetcher,
)
from his_config_governance.pipeline.stages.impact import (
    DependencyGraph,
    Edge,
    EdgeType,
    ImpactStage as _DeepImpactStage,
    kind_subsystem_delta,
)
from his_config_governance.pipeline.stages.impact_types import ImpactSummary
from his_config_governance.pipeline.stages.stages_skeleton import (
    ComplianceFinding,
    PipelineStage,
)

# 深度版覆盖骨架版(同形 class 名)
ComplianceStage = _DeepComplianceStage
ImpactStage = _DeepImpactStage
DryRunStage = _DeepDryRunStage
ConfirmStage = _DeepConfirmStage
ApplyStage = _DeepApplyStage
# DryRunResult 优先暴露深度版(含 cached / large_diff / created_at)
DryRunResult = _DeepDryRunResult
# ConfirmationToken 优先暴露深度版(含 token_id / state / issued_at / expires_at)
ConfirmationToken = _DeepConfirmationToken
# ApplyResult 优先暴露深度版(含 cached / last_attempt_at / escalated / attempts)
ApplyResult = _DeepApplyResult

__all__ = [
    # 基类
    "PipelineStage",
    # 五阶段
    "ComplianceStage",
    "ImpactStage",
    "DryRunStage",
    "ConfirmStage",
    "ApplyStage",
    # 阶段结果载体
    "ComplianceFinding",
    "ComplianceCheckOutcome",
    "DryRunResult",
    "ConfirmationToken",
    "ApplyResult",
    "ImpactSummary",
    # 合规深度
    "ComplianceRule",
    "ComplianceRuleRegistry",
    "JsonSchemaValidator",
    "SchemaValidationError",
    # 影响面深度
    "DependencyGraph",
    "Edge",
    "EdgeType",
    "kind_subsystem_delta",
    # dryrun 深度
    "DiffSummary",
    "FieldDiff",
    "RollbackPlan",
    "RollbackStep",
    "RollbackKind",
    "DiffCalculator",
    "RollbackPlanner",
    "StubFetcher",
    # confirm 深度
    "ApprovalBackend",
    "InMemoryApprovalBackend",
    "get_default_backend",
    "set_default_backend",
    "reset_default_backend",
    # apply 深度
    "FailureReason",
    "ApplyBackend",
    "WriteResult",
    "ApplyStore",
    "InMemoryApplyStore",
    "get_default_store",
    "set_default_store",
    "reset_default_store",
    "payload_hash",
]