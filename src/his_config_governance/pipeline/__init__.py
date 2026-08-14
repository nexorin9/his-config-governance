"""治理管线模块 —— `ConfigChangePipeline` + 五 Stage + 引擎宿主。

对外暴露:
- `ConfigChangePipeline`: 管线抽象基类（对齐 SurveyActionPipelineConnector）
- `SequentialConfigChangePipeline`: 顺序五阶段内置实现
- `PipelineRunResult`: 管线执行结果载体
- 五阶段:ComplianceStage / ImpactStage / DryRunStage / ConfirmStage / ApplyStage
- 阶段结果载体:DryRunResult / ApplyResult / ConfirmationToken / ComplianceFinding
- `HisConfigEngineHost`: 引擎宿主与生命周期（对齐 EngineHostConnector +
  DevopsPipelineAdmin.initialize/shutdown 模板）
- `EngineHostAuditEvent`: 引擎宿主审计事件载体
"""

from his_config_governance.pipeline.engine_host import (
    EngineHostAuditEvent,
    HisConfigEngineHost,
)
from his_config_governance.pipeline.pipeline_connector import (
    ConfigChangePipeline,
    PipelineRunResult,
    SequentialConfigChangePipeline,
)
from his_config_governance.pipeline.stages import (
    ApplyResult,
    ApplyStage,
    ComplianceFinding,
    ComplianceStage,
    ConfirmStage,
    ConfirmationToken,
    DryRunResult,
    DryRunStage,
    ImpactStage,
    PipelineStage,
)

__all__ = [
    # 抽象 + 主路径
    "ConfigChangePipeline",
    "SequentialConfigChangePipeline",
    "PipelineRunResult",
    # 五阶段
    "ComplianceStage",
    "ImpactStage",
    "DryRunStage",
    "ConfirmStage",
    "ApplyStage",
    "PipelineStage",
    # 阶段结果载体
    "ComplianceFinding",
    "DryRunResult",
    "ConfirmationToken",
    "ApplyResult",
    # 引擎宿主 + 审计事件
    "HisConfigEngineHost",
    "EngineHostAuditEvent",
]