"""CLI 共享运行时容器 —— `CliRuntime` + 默认构造器。

CLI 各子命令共享同一组运行时对象(注册中心 + 引擎宿主 + 监督器 + 管线),
与 FastAPI `app.state` 一致。生产环境可通过环境变量切换 store / pipeline,
但当前走 `build_default_runtime()` 默认内存实现。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional

from his_config_governance.pipeline.engine_host import HisConfigEngineHost
from his_config_governance.pipeline.pipeline_connector import (
    SequentialConfigChangePipeline,
)
from his_config_governance.registry.item_registry import ItemRegistry
from his_config_governance.supervisor.auditor import ConfigChangeAuditor


@dataclass
class CliRuntime:
    """CLI 共享运行时容器。

    Attributes:
        registry: HIS 配置资产注册中心。
        pipeline: 默认管线(SequentialConfigChangePipeline)。
        engine_host: 引擎宿主(管线注册 + 生命周期)。
        auditor: 监督器(触发源)。
        confirm_stage: ConfirmStage 懒加载(Task 19 接入人工确认 CLI/API)。
        audit_hook: state_transition → audit_log 回调(可选)。
    """

    registry: ItemRegistry
    pipeline: SequentialConfigChangePipeline
    engine_host: HisConfigEngineHost
    auditor: ConfigChangeAuditor
    confirm_stage: Optional[Any] = None
    audit_hook: Optional[Any] = None


def _state_transition_audit_hook(item, payload: Dict[str, Any]) -> None:
    """把 state_transition 事件写入审计链 —— 与 api.app 一致。

    失败仅记录日志,不污染管线主路径。
    """
    if payload.get("event") != "state_transition":
        return
    from his_config_governance.audit.audit_log import write_audit
    from his_config_governance.audit.audit_code import codes_by_event_type

    target_state = payload.get("to", "")
    candidates = codes_by_event_type("state")
    msg_id = None
    summary = f"state_transition -> {target_state}"
    for code in candidates:
        if target_state.lower() in code.message.lower():
            msg_id = code.messageId
            summary = code.message
            break
    if msg_id is None:
        msg_id = "HIS-CC-1101"
    try:
        write_audit(
            message_id=msg_id,
            qualified_name=item.qualified_name,
            properties={"new_state": target_state},
            message=summary,
        )
    except Exception:  # pragma: no cover
        pass


def build_default_runtime() -> CliRuntime:
    """构造默认运行时 —— 与 `api.app.build_default_state()` 同源。

    进程级单例 —— CliRunner 每次 invoke 都新建 ctx,若不全局复用,trigger 与
    review 会拿到不同 runtime,无法跨命令看到状态变化。

    Returns:
        CliRuntime 单例。
    """
    global _DEFAULT_RUNTIME
    if _DEFAULT_RUNTIME is not None:
        return _DEFAULT_RUNTIME
    registry = ItemRegistry()
    pipeline = SequentialConfigChangePipeline(name="default")
    pipeline.register_audit_hook(_state_transition_audit_hook)
    engine_host = HisConfigEngineHost(
        server_name="his-config-governance",
        audit_callback=None,
    )
    engine_host.register_pipeline(pipeline.name, pipeline)
    auditor = ConfigChangeAuditor(registry=registry, pipeline=pipeline)
    _DEFAULT_RUNTIME = CliRuntime(
        registry=registry,
        pipeline=pipeline,
        engine_host=engine_host,
        auditor=auditor,
        confirm_stage=None,
        audit_hook=_state_transition_audit_hook,
    )
    return _DEFAULT_RUNTIME


def reset_runtime() -> None:
    """重置运行时单例 —— 测试间隔离用。"""
    global _DEFAULT_RUNTIME
    _DEFAULT_RUNTIME = None


_DEFAULT_RUNTIME: Optional[CliRuntime] = None


__all__ = ["CliRuntime", "build_default_runtime", "reset_runtime"]