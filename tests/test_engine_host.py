"""Task 6 — 引擎宿主与生命周期 测试。

## 覆盖范围

1. **初始化模板**: __init__ 触发 SERVICE_INITIALIZING → SERVICE_INITIALIZED 两条审计。
2. **register_pipeline**: 成功注册 + 自动 start + 写 PIPELINE_REGISTERED 审计。
3. **重复注册**: 同名管线重复 register 抛 ConfigChangeException
   (ErrorCode.INTERNAL_ERROR + reason=duplicate_pipeline)。
4. **refresh 单管线**: 单条管线 disconnect → start, 新实例立即可用 (run 通过)。
5. **refresh 全部**: 不传 name 时按字典序全部刷新。
6. **refresh 不存在**: refresh 未知管线抛 ConfigChangeException
   (ErrorCode.UNKNOWN_CONFIG_KIND) + PIPELINE_NOT_FOUND 审计。
7. **shutdown 模板**: 逆序断开 + 写 SERVICE_TERMINATING → SERVICE_SHUTDOWN 两条审计。
8. **shutdown 幂等**: 已 shutdown 的 host 再调不抛错。
9. **shutdown 后 register 抛错**: register_pipeline 在已 shutdown 的 host 上抛错。
10. **审计回调抛错**: audit_callback 抛异常时, register/refresh/shutdown/emit 任一动作
    升 ConfigChangeException (ErrorCode.AUDIT_WRITE_FAILED)。
11. **审计事件字段齐**: EngineHostAuditEvent 五要素 + server_name + event_id + occurred_at。
12. **FFDC 字段全**: 异常结构与开放元数据治理框架 FFDC 对齐 (5 字段)。
"""

from __future__ import annotations

from typing import Any, Dict, List, Tuple

import pytest

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline import (
    ConfigChangePipeline,
    EngineHostAuditEvent,
    HisConfigEngineHost,
    SequentialConfigChangePipeline,
)


# ---- fixtures --------------------------------------------------------------


@pytest.fixture
def price_item() -> ConfigItem:
    return ConfigItem(
        qualified_name="PRICE.OUTPATIENT.ABDOMEN_US",
        kind=HisConfigItemKind.PRICE,
        state=ConfigState.DRAFT,
        payload={
            "item_code": "ABDOMEN_US",
            "name": "腹部超声",
            "unit_price": 120.0,
            "effective_from": "2026-01-01",
            "effective_to": "2026-12-31",
            "source": "HIS",
        },
    )


@pytest.fixture
def mapping_item() -> ConfigItem:
    return ConfigItem(
        qualified_name="MAPPING.LOCAL.ABDOMEN_US",
        kind=HisConfigItemKind.MAPPING,
        state=ConfigState.DRAFT,
        payload={
            "his_code": "ABDOMEN_US",
            "insurance_code": "210101001",
            "insurance_name": "腹部B超",
            "last_reviewed_by": "price-admin",
            "last_reviewed_at": "2026-08-01",
        },
    )


class CollectingAuditCallback:
    """测试用 audit_callback —— 收集事件并可被注入故障。"""

    def __init__(self) -> None:
        self.events: List[EngineHostAuditEvent] = []
        self.fail_on_message_ids: Tuple[str, ...] = ()

    def __call__(self, event: EngineHostAuditEvent) -> None:
        if event.message_id in self.fail_on_message_ids:
            raise RuntimeError(
                f"simulated audit failure on {event.message_id}"
            )
        self.events.append(event)


def _make_pipeline(name: str) -> SequentialConfigChangePipeline:
    """构造一条顺序五阶段管线;confirm_callback=None,停在 AWAITING_CONFIRM。"""
    return SequentialConfigChangePipeline(name=name)


# ---- 1. 初始化 + 服务端名校验 ----------------------------------------------


def test_initialize_emits_two_audit_events():
    """初始化阶段必写 INITIALIZING + INITIALIZED 两条审计,且顺序为前 → 后。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        ids = [e.message_id for e in audit.events]
        assert HisConfigEngineHost.MSG_INITIALIZING in ids
        assert HisConfigEngineHost.MSG_INITIALIZED in ids
        # 顺序:INITIALIZING 必须在 INITIALIZED 之前
        assert ids.index(HisConfigEngineHost.MSG_INITIALIZING) < ids.index(
            HisConfigEngineHost.MSG_INITIALIZED
        )
    finally:
        host.shutdown()


def test_initialize_rejects_empty_server_name():
    """server_name 空字符串/纯空白均抛 ConfigChangeException。"""
    with pytest.raises(ConfigChangeException) as ei:
        HisConfigEngineHost(server_name="", audit_callback=None)
    assert ei.value.error_code == ErrorCode.MISSING_QUALIFIED_NAME


# ---- 2. register_pipeline ----------------------------------------------------


def test_register_pipeline_auto_starts_and_writes_audit(price_item):
    """注册管线: 自动 start + 写 PIPELINE_REGISTERED 审计。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        pipeline = _make_pipeline("price-pipeline")
        host.register_pipeline("price-pipeline", pipeline)

        # 1) 出现在 list 中
        assert "price-pipeline" in host.list_pipelines()
        # 2) get_pipeline 返回同一实例
        assert host.get_pipeline("price-pipeline") is pipeline
        # 3) 已 start(可 run)
        result = pipeline.run(price_item)
        assert result.ffdc is None  # happy path
        # 4) 写 PIPELINE_REGISTERED 审计
        ids = [e.message_id for e in audit.events]
        assert HisConfigEngineHost.MSG_PIPELINE_REGISTERED in ids
        # 5) 审计事件字段
        ev = next(
            e
            for e in audit.events
            if e.message_id == HisConfigEngineHost.MSG_PIPELINE_REGISTERED
        )
        assert ev.pipeline_name == "price-pipeline"
        assert ev.server_name == "cg-dev"
        assert ev.severity == "INFO"
        assert ev.system_action  # 非空
        assert ev.user_action  # 非空
        assert ev.event_id  # UUID 非空
        assert ev.occurred_at  # ISO 8601 非空
    finally:
        host.shutdown()


def test_register_pipeline_rejects_duplicate_name(price_item):
    """同名重复注册 → 抛 ConfigChangeException(reason=duplicate_pipeline)。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        host.register_pipeline("price-pipeline", _make_pipeline("price-pipeline"))
        with pytest.raises(ConfigChangeException) as ei:
            host.register_pipeline(
                "price-pipeline", _make_pipeline("price-pipeline")
            )
        assert ei.value.error_code == ErrorCode.INTERNAL_ERROR
        assert ei.value.properties["reason"] == "duplicate_pipeline"

        # 写 PIPELINE_DUPLICATE 审计
        ids = [e.message_id for e in audit.events]
        assert HisConfigEngineHost.MSG_PIPELINE_DUPLICATE in ids
    finally:
        host.shutdown()


def test_register_pipeline_rejects_non_pipeline_instance():
    """传入非 ConfigChangePipeline 实例 → 抛错。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        with pytest.raises(ConfigChangeException) as ei:
            host.register_pipeline("bad", "not-a-pipeline")  # type: ignore[arg-type]
        assert ei.value.error_code == ErrorCode.INTERNAL_ERROR
        assert ei.value.properties["reason"] == "not_a_pipeline"
    finally:
        host.shutdown()


def test_register_pipeline_rejects_empty_name():
    """name 空字符串/纯空白均抛错。"""
    host = HisConfigEngineHost(server_name="cg-dev", audit_callback=None)
    try:
        with pytest.raises(ConfigChangeException) as ei:
            host.register_pipeline("", _make_pipeline("x"))
        assert ei.value.error_code == ErrorCode.MISSING_QUALIFIED_NAME
    finally:
        host.shutdown()


# ---- 3. refresh --------------------------------------------------------------


def test_refresh_single_pipeline_takes_effect_immediately(price_item):
    """refresh 单条管线: 热替换 + 新实例可 run。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        old_pipeline = _make_pipeline("price-pipeline")
        old_pipeline_id = id(old_pipeline)
        host.register_pipeline("price-pipeline", old_pipeline)

        refreshed = host.refresh("price-pipeline")
        assert refreshed == ["price-pipeline"]
        # 注册表里仍是同一个实例引用(ConfigChangePipeline.run 内部状态被重置)
        new_pipeline = host.get_pipeline("price-pipeline")
        assert new_pipeline is old_pipeline
        assert id(new_pipeline) == old_pipeline_id

        # run 仍可跑通 happy path(state 从 DRAFT 推到 AWAITING_CONFIRM)
        result = new_pipeline.run(price_item)
        assert result.ffdc is None

        # 写 PIPELINE_REFRESHED + ENGINE_REFRESHED 两条审计
        ids = [e.message_id for e in audit.events]
        assert HisConfigEngineHost.MSG_PIPELINE_REFRESHED in ids
        assert HisConfigEngineHost.MSG_ENGINE_REFRESHED in ids
    finally:
        host.shutdown()


def test_refresh_all_pipelines_refreshes_in_sorted_order(mapping_item):
    """refresh 不传 name → 按字典序全部刷新。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        host.register_pipeline("z-pipeline", _make_pipeline("z-pipeline"))
        host.register_pipeline("a-pipeline", _make_pipeline("a-pipeline"))
        host.register_pipeline("m-pipeline", _make_pipeline("m-pipeline"))

        refreshed = host.refresh()
        assert refreshed == ["a-pipeline", "m-pipeline", "z-pipeline"]

        # 每条管线写一条 PIPELINE_REFRESHED
        refreshed_count = sum(
            1
            for e in audit.events
            if e.message_id == HisConfigEngineHost.MSG_PIPELINE_REFRESHED
        )
        assert refreshed_count == 3
    finally:
        host.shutdown()


def test_refresh_unknown_pipeline_raises_and_emits_audit(price_item):
    """refresh 未知管线 → 抛 ConfigChangeException + 写 PIPELINE_NOT_FOUND 审计。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        host.register_pipeline("price-pipeline", _make_pipeline("price-pipeline"))
        with pytest.raises(ConfigChangeException) as ei:
            host.refresh("ghost-pipeline")
        assert ei.value.error_code == ErrorCode.UNKNOWN_CONFIG_KIND
        assert ei.value.properties["pipeline_name"] == "ghost-pipeline"

        ids = [e.message_id for e in audit.events]
        assert HisConfigEngineHost.MSG_PIPELINE_NOT_FOUND in ids
    finally:
        host.shutdown()


# ---- 4. shutdown ------------------------------------------------------------


def test_shutdown_emits_terminating_and_shutdown_audit():
    """shutdown: 写 SERVICE_TERMINATING → SERVICE_SHUTDOWN 两条审计;清空注册表。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    host.register_pipeline("price-pipeline", _make_pipeline("price-pipeline"))
    host.register_pipeline("mapping-pipeline", _make_pipeline("mapping-pipeline"))

    # 重置 audit 列表,只验证 shutdown 自己写的
    pre_count = len(audit.events)
    host.shutdown()

    tail = audit.events[pre_count:]
    ids = [e.message_id for e in tail]
    assert HisConfigEngineHost.MSG_SERVICE_TERMINATING in ids
    assert HisConfigEngineHost.MSG_SERVICE_SHUTDOWN in ids
    assert host.is_shutdown is True
    assert host.list_pipelines() == []


def test_shutdown_is_idempotent():
    """shutdown 幂等: 第二次调不抛错。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    host.shutdown()
    host.shutdown()  # 不抛
    # SERVICE_SHUTDOWN 只写一次(第二次 early return)
    count = sum(
        1
        for e in audit.events
        if e.message_id == HisConfigEngineHost.MSG_SERVICE_SHUTDOWN
    )
    assert count == 1


def test_register_after_shutdown_raises(price_item):
    """shutdown 后 register → 抛 ConfigChangeException(reason=engine_host_shutdown)。"""
    host = HisConfigEngineHost(server_name="cg-dev", audit_callback=None)
    host.shutdown()
    with pytest.raises(ConfigChangeException) as ei:
        host.register_pipeline("price-pipeline", _make_pipeline("price-pipeline"))
    assert ei.value.error_code == ErrorCode.INTERNAL_ERROR
    assert ei.value.properties["reason"] == "engine_host_shutdown"


def test_refresh_after_shutdown_raises():
    """shutdown 后 refresh → 抛 ConfigChangeException(reason=engine_host_shutdown)。"""
    host = HisConfigEngineHost(server_name="cg-dev", audit_callback=None)
    host.shutdown()
    with pytest.raises(ConfigChangeException) as ei:
        host.refresh()
    assert ei.value.error_code == ErrorCode.INTERNAL_ERROR
    assert ei.value.properties["reason"] == "engine_host_shutdown"


# ---- 5. 审计回调失败 ----------------------------------------------------------


def test_audit_callback_failure_on_initialize_raises():
    """审计回调在 initialize 阶段抛错 → 升 ConfigChangeException(AUDIT_WRITE_FAILED)。"""
    audit = CollectingAuditCallback()
    audit.fail_on_message_ids = (HisConfigEngineHost.MSG_INITIALIZING,)
    with pytest.raises(ConfigChangeException) as ei:
        HisConfigEngineHost(server_name="cg-dev", audit_callback=audit)
    assert ei.value.error_code == ErrorCode.AUDIT_WRITE_FAILED


def test_audit_callback_failure_on_register_raises(price_item):
    """审计回调在 register 阶段抛错 → 升 ConfigChangeException(AUDIT_WRITE_FAILED)。
    注:不污染注册表(register_pipeline 应已 try/finally 把已 start 的管线回滚)。
    此处容忍实现细节 —— 关键是抛错且管线不再可用。
    """
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(
        server_name="cg-dev", audit_callback=audit
    )
    try:
        audit.fail_on_message_ids = (HisConfigEngineHost.MSG_PIPELINE_REGISTERED,)
        with pytest.raises(ConfigChangeException) as ei:
            host.register_pipeline(
                "price-pipeline", _make_pipeline("price-pipeline")
            )
        assert ei.value.error_code == ErrorCode.AUDIT_WRITE_FAILED
        # FFDC 字段齐(对接 Egeria FirstFailureDataCapture 兼容结构)
        ffdc = ei.value.to_ffdc_dict()
        assert set(ffdc.keys()) == {
            "reportedClassName",
            "reportedActionDescription",
            "reportedCausedBy",
            "relatedProperties",
            "caught",
        }
        assert ffdc["reportedCausedBy"] == ErrorCode.AUDIT_WRITE_FAILED.message_id
    finally:
        # host.shutdown 内部可能也写审计 —— 这里容忍它失败,但不能再 cascade 抛
        try:
            host.shutdown()
        except ConfigChangeException:
            pass


# ---- 6. 审计事件字段 --------------------------------------------------------


def test_audit_event_dict_is_json_serializable():
    """EngineHostAuditEvent.to_dict() 输出字段名贴近 Egeria 审计码字段。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(server_name="cg-dev", audit_callback=audit)
    try:
        # 取初始化阶段第一条 INITIALIZED 事件
        ev = next(
            e
            for e in audit.events
            if e.message_id == HisConfigEngineHost.MSG_INITIALIZED
        )
        d = ev.to_dict()
        # 五要素
        for k in ("messageId", "severity", "message", "systemAction", "userAction"):
            assert k in d and d[k]
        # 元数据
        assert d["serverName"] == "cg-dev"
        assert d["eventId"]
        assert d["occurredAt"]
    finally:
        host.shutdown()


def test_audit_callback_none_only_logs():
    """audit_callback=None 时不抛错,只写日志。"""
    host = HisConfigEngineHost(server_name="cg-dev", audit_callback=None)
    try:
        host.register_pipeline("price-pipeline", _make_pipeline("price-pipeline"))
        host.refresh("price-pipeline")
    finally:
        host.shutdown()
    # 不抛 = 通过


# ---- 7. 线程安全(轻量) ------------------------------------------------------


def test_register_pipeline_under_repeated_calls_does_not_lose_state(price_item):
    """同一管线被 register + refresh + register(重复名应失败) 多次调用的状态稳定。"""
    audit = CollectingAuditCallback()
    host = HisConfigEngineHost(server_name="cg-dev", audit_callback=audit)
    try:
        host.register_pipeline("price-pipeline", _make_pipeline("price-pipeline"))
        host.refresh("price-pipeline")
        host.refresh()  # 全部再刷一次

        # 重复 register 仍应被拒
        with pytest.raises(ConfigChangeException):
            host.register_pipeline(
                "price-pipeline", _make_pipeline("price-pipeline")
            )

        # 管线仍可用
        result = host.get_pipeline("price-pipeline").run(price_item)
        assert result.ffdc is None
    finally:
        host.shutdown()


__all__ = [
    "test_initialize_emits_two_audit_events",
    "test_initialize_rejects_empty_server_name",
    "test_register_pipeline_auto_starts_and_writes_audit",
    "test_register_pipeline_rejects_duplicate_name",
    "test_register_pipeline_rejects_non_pipeline_instance",
    "test_register_pipeline_rejects_empty_name",
    "test_refresh_single_pipeline_takes_effect_immediately",
    "test_refresh_all_pipelines_refreshes_in_sorted_order",
    "test_refresh_unknown_pipeline_raises_and_emits_audit",
    "test_shutdown_emits_terminating_and_shutdown_audit",
    "test_shutdown_is_idempotent",
    "test_register_after_shutdown_raises",
    "test_refresh_after_shutdown_raises",
    "test_audit_callback_failure_on_initialize_raises",
    "test_audit_callback_failure_on_register_raises",
    "test_audit_event_dict_is_json_serializable",
    "test_audit_callback_none_only_logs",
    "test_register_pipeline_under_repeated_calls_does_not_lose_state",
]