"""类型注册中心测试 —— 覆盖 Task 4 验收故事:

- 四类（PRICE/MAPPING/BUNDLE/INTERFACE）注册成功并按 qualified_name 复用
- mapping 一致性测试通过
- CatalogTarget 状态切换有审计写盘(经 FFDC 异常路径)
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.registry import (
    CatalogTarget,
    CatalogTargetState,
    ConfigFieldMapping,
    FieldMappingRegistry,
    ItemRegistry,
    MemoryItemStore,
)


# ============================================================
# ItemRegistry —— 四类注册 + qualified_name 复用 + 持久化钩子
# ============================================================


def _make_item(qn: str, kind: HisConfigItemKind, payload: dict | None = None) -> ConfigItem:
    return ConfigItem(
        qualified_name=qn,
        kind=kind,
        state=ConfigState.DRAFT,
        payload=payload or {"unit_price": 100},
    )


def test_register_four_kinds_all_succeed():
    """PRICE/MAPPING/BUNDLE/INTERFACE 四类均能成功注册。"""
    reg = ItemRegistry()
    for kind in (
        HisConfigItemKind.PRICE,
        HisConfigItemKind.MAPPING,
        HisConfigItemKind.BUNDLE,
        HisConfigItemKind.INTERFACE,
    ):
        qn = f"{kind.code_prefix}.OUTPATIENT.{kind.value}.001"
        item = reg.register(_make_item(qn, kind))
        assert item.kind == kind
        assert item.qualified_name == qn

    assert len(reg) == 4


def test_register_same_qualified_name_is_idempotent():
    """同一 qualified_name 多次 register 覆盖并复用同一槽位。"""
    reg = ItemRegistry()
    qn = "PRC.OUTPATIENT.ABC.001"
    item_a = reg.register(
        ConfigItem(qn, HisConfigItemKind.PRICE, ConfigState.DRAFT, {"unit_price": 100})
    )
    item_b = reg.register(
        ConfigItem(qn, HisConfigItemKind.PRICE, ConfigState.COMPLIANCE_OK, {"unit_price": 200})
    )

    assert item_a.qualified_name == item_b.qualified_name == qn
    # 最新 payload / state 覆盖
    looked_up = reg.lookup(qn)
    assert looked_up is not None
    assert looked_up.state == ConfigState.COMPLIANCE_OK
    assert looked_up.payload["unit_price"] == 200
    assert len(reg) == 1


def test_register_rejects_blank_qualified_name():
    """qualified_name 空字符串 → FFDC 异常,MISSING_QUALIFIED_NAME。"""
    reg = ItemRegistry()
    with pytest.raises(ConfigChangeException) as exc_info:
        reg.register(_make_item("   ", HisConfigItemKind.PRICE))
    assert exc_info.value.error_code == ErrorCode.MISSING_QUALIFIED_NAME


def test_register_rejects_unknown_kind():
    """非枚举 kind → FFDC 异常,UNKNOWN_CONFIG_KIND。"""
    reg = ItemRegistry()
    with pytest.raises(ConfigChangeException) as exc_info:
        bad = ConfigItem(
            qualified_name="PRC.X",
            kind="PRICE",  # type: ignore[arg-type]
            state=ConfigState.DRAFT,
        )
        reg.register(bad)
    assert exc_info.value.error_code == ErrorCode.UNKNOWN_CONFIG_KIND


def test_lookup_returns_none_for_unknown():
    """未知 qualified_name 返回 None,不抛异常。"""
    reg = ItemRegistry()
    assert reg.lookup("NOPE.NOT.EXIST") is None


def test_list_by_kind_returns_sorted_subset():
    """list_by_kind 返回该 kind 全部项,按 qualified_name 字典序。"""
    reg = ItemRegistry()
    for qn in [
        "PRC.B.001",
        "PRC.A.001",
        "PRC.C.001",
        "MAP.A.001",
    ]:
        kind = HisConfigItemKind.MAPPING if qn.startswith("MAP") else HisConfigItemKind.PRICE
        reg.register(_make_item(qn, kind))

    prices = reg.list_by_kind(HisConfigItemKind.PRICE)
    assert [p.qualified_name for p in prices] == [
        "PRC.A.001",
        "PRC.B.001",
        "PRC.C.001",
    ]
    mappings = reg.list_by_kind(HisConfigItemKind.MAPPING)
    assert [m.qualified_name for m in mappings] == ["MAP.A.001"]
    interfaces = reg.list_by_kind(HisConfigItemKind.INTERFACE)
    assert interfaces == []


def test_unregister_removes_item():
    """unregister 删除后 lookup 返回 None + 持久化 store 也删除。"""
    store = MemoryItemStore()
    reg = ItemRegistry(store=store)
    reg.register(_make_item("PRC.X.001", HisConfigItemKind.PRICE))
    assert len(store) == 1

    reg.unregister("PRC.X.001")
    assert reg.lookup("PRC.X.001") is None
    assert len(store) == 0
    # 不存在的 qualified_name 不报错
    reg.unregister("PRC.NOT.EXIST")


def test_register_persists_via_store():
    """register 调用 store.persist;切换 store 后,新 store 收到数据。"""
    store_a = MemoryItemStore()
    reg = ItemRegistry(store=store_a)
    reg.register(_make_item("PRC.X.001", HisConfigItemKind.PRICE))
    assert len(store_a) == 1

    # 切换后端;旧 store 仍保留旧数据(便于迁移审计)
    store_b = MemoryItemStore()
    reg.set_store(store_b)
    reg.register(_make_item("PRC.Y.001", HisConfigItemKind.PRICE))
    assert len(store_b) == 1
    assert len(store_a) == 1  # 旧 store 不动


# ============================================================
# FieldMappingRegistry —— parent/child + 一致性 + 多子系统
# ============================================================


def _mapping(parent: str, child: str, subsystem: str = "ORDER") -> ConfigFieldMapping:
    return ConfigFieldMapping(
        parent=parent,
        child=child,
        subsystem=subsystem,
        direction="OUT",
        notes=f"{subsystem} mapping for {parent}",
    )


def test_add_mapping_then_resolve():
    """添加一条后,按 (parent, child) 能查回。"""
    fm = FieldMappingRegistry()
    m = fm.add_mapping(_mapping("PRC.OUTPATIENT.ABC", "ORDER.ITEM.CHARGE_CODE"))
    assert m.parent == "PRC.OUTPATIENT.ABC"

    resolved = fm.resolve_mapping("PRC.OUTPATIENT.ABC", "ORDER.ITEM.CHARGE_CODE")
    assert len(resolved) == 1
    assert resolved[0].child == "ORDER.ITEM.CHARGE_CODE"


def test_resolve_mapping_with_no_child_returns_all_subsystems():
    """一条 PRICE 映射到 ORDER/CHARGE/INSURANCE 三子系统;child=None 时返全部。"""
    fm = FieldMappingRegistry()
    parent = "PRC.OUTPATIENT.ABC"
    fm.add_mapping(_mapping(parent, "ORDER.ITEM.CHARGE_CODE", "ORDER"))
    fm.add_mapping(_mapping(parent, "CHARGE.ITEM.PRICE_REF", "CHARGE"))
    fm.add_mapping(_mapping(parent, "INSURANCE.UPLOAD.SHEET", "INSURANCE"))

    all_mappings = fm.resolve_mapping(parent)
    subsystems = {m.subsystem for m in all_mappings}
    assert subsystems == {"ORDER", "CHARGE", "INSURANCE"}
    assert len(all_mappings) == 3


def test_duplicate_parent_child_raises():
    """同 (parent, child) 重复 add → FFDC 异常,COMPLIANCE_PAYLOAD_INVALID。"""
    fm = FieldMappingRegistry()
    fm.add_mapping(_mapping("PRC.X", "ORDER.A"))
    with pytest.raises(ConfigChangeException) as exc_info:
        fm.add_mapping(_mapping("PRC.X", "ORDER.A", subsystem="DIFFERENT"))
    assert exc_info.value.error_code == ErrorCode.COMPLIANCE_PAYLOAD_INVALID
    # FFDC properties 应含冲突双方 subsystem
    p = exc_info.value.properties
    assert p["parent"] == "PRC.X"
    assert p["child"] == "ORDER.A"


def test_invalid_direction_rejected_at_construction():
    """direction 不在 {IN, OUT, BIDIRECTIONAL} → 直接抛 ConfigChangeException。"""
    with pytest.raises(ConfigChangeException) as exc_info:
        ConfigFieldMapping(parent="PRC.X", child="ORDER.A", subsystem="ORDER", direction="WRONG")
    assert exc_info.value.error_code == ErrorCode.COMPLIANCE_PAYLOAD_INVALID


def test_consistency_check_flags_no_duplicate_in_normal_case():
    """正常情况下 check_consistency 返回空列表。"""
    fm = FieldMappingRegistry()
    fm.add_mapping(_mapping("PRC.A", "ORDER.1", "ORDER"))
    fm.add_mapping(_mapping("PRC.A", "CHARGE.1", "CHARGE"))
    fm.add_mapping(_mapping("PRC.B", "ORDER.1", "ORDER"))
    assert fm.check_consistency() == []


def test_remove_mapping_clears_lookup():
    """remove_mapping 后 resolve_mapping 返空。"""
    fm = FieldMappingRegistry()
    fm.add_mapping(_mapping("PRC.A", "ORDER.1", "ORDER"))
    fm.remove_mapping("PRC.A", "ORDER.1")
    assert fm.resolve_mapping("PRC.A", "ORDER.1") == []
    # 不存在的 (parent, child) 不报错
    fm.remove_mapping("PRC.A", "ORDER.1")


def test_list_by_subsystem_for_subsystem_inventory():
    """list_by_subsystem 只返该子系统的 mapping。"""
    fm = FieldMappingRegistry()
    fm.add_mapping(_mapping("PRC.A", "ORDER.1", "ORDER"))
    fm.add_mapping(_mapping("PRC.B", "ORDER.2", "ORDER"))
    fm.add_mapping(_mapping("PRC.A", "INV.1", "INVENTORY"))

    order = fm.list_by_subsystem("ORDER")
    assert {m.child for m in order} == {"ORDER.1", "ORDER.2"}
    inv = fm.list_by_subsystem("INVENTORY")
    assert len(inv) == 1
    assert inv[0].subsystem == "INVENTORY"


# ============================================================
# CatalogTarget —— 状态机 + 重试退避 + FFDC 异常
# ============================================================


def test_catalog_target_initial_state_is_queued():
    """新创建的 CatalogTarget 默认 QUEUED,last_attempt_at 为空。"""
    ct = CatalogTarget(qualified_name="PRC.X")
    assert ct.state == CatalogTargetState.QUEUED
    assert ct.retry_count == 0
    assert ct.last_attempt_at is None


def test_catalog_target_happy_path_transitions():
    """happy path:QUEUED → PROCESSING → DONE。"""
    ct = CatalogTarget(qualified_name="PRC.X")
    ct.transition(CatalogTargetState.PROCESSING)
    assert ct.state == CatalogTargetState.PROCESSING
    assert ct.last_attempt_at is not None

    ct.transition(CatalogTargetState.DONE)
    assert ct.state == CatalogTargetState.DONE
    assert ct.retry_count == 0


def test_catalog_target_retry_loop():
    """FAILED → QUEUED 允许;retry_count 累加。"""
    ct = CatalogTarget(qualified_name="PRC.X")
    ct.transition(CatalogTargetState.PROCESSING)
    ct.mark_failed(note="first attempt failed")
    assert ct.state == CatalogTargetState.FAILED

    # 人工介入后重新入队
    ct.mark_retry(note="manual retry #1")
    assert ct.state == CatalogTargetState.QUEUED
    assert ct.retry_count == 1

    ct.mark_retry()
    assert ct.retry_count == 2


def test_catalog_target_illegal_transition_raises_ffdc():
    """非法切换 → FFDC 异常,INVALID_TRANSITION,properties 含 current/target/allowed。"""
    ct = CatalogTarget(qualified_name="PRC.X")
    ct.transition(CatalogTargetState.PROCESSING)
    ct.transition(CatalogTargetState.DONE)

    with pytest.raises(ConfigChangeException) as exc_info:
        # DONE → PROCESSING 不在 ALLOWED(只能 DONE → QUEUED)
        ct.transition(CatalogTargetState.PROCESSING)
    assert exc_info.value.error_code == ErrorCode.INVALID_TRANSITION
    p = exc_info.value.properties
    assert p["current_state"] == "DONE"
    assert p["target_state"] == "PROCESSING"
    assert "QUEUED" in p["allowed"]


def test_catalog_target_idempotent_same_state():
    """相同状态 transition 幂等,更新 last_attempt_at + note。"""
    ct = CatalogTarget(qualified_name="PRC.X")
    first = ct.last_attempt_at
    ct.transition(CatalogTargetState.QUEUED, note="noop")
    assert ct.state == CatalogTargetState.QUEUED
    assert ct.note == "noop"
    assert ct.last_attempt_at is not None
    if first is not None:
        assert ct.last_attempt_at >= first


def test_catalog_target_ffdc_includes_event_id_when_provided():
    """非法切换的 FFDC properties 含 event_id,便于审计追溯。"""
    ct = CatalogTarget(qualified_name="PRC.X", event_id="evt-42")
    ct.transition(CatalogTargetState.PROCESSING)
    ct.transition(CatalogTargetState.DONE)
    with pytest.raises(ConfigChangeException) as exc_info:
        ct.transition(CatalogTargetState.PROCESSING)
    assert exc_info.value.properties["event_id"] == "evt-42"
    assert exc_info.value.properties["qualified_name"] == "PRC.X"


# ============================================================
# 集成：registry → mapping → catalog_target 串起来
# ============================================================


def test_registry_mapping_catalog_integration():
    """端到端：注册 → 映射 → 入队 → 触发管线（happy path）。"""
    reg = ItemRegistry()
    fm = FieldMappingRegistry()
    parent = "PRC.OUTPATIENT.ABC.001"
    reg.register(
        ConfigItem(
            qualified_name=parent,
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={"unit_price": 150, "currency": "CNY"},
        )
    )
    fm.add_mapping(_mapping(parent, "ORDER.ITEM.CHARGE_CODE", "ORDER"))
    fm.add_mapping(_mapping(parent, "CHARGE.ITEM.PRICE_REF", "CHARGE"))

    # 监督器扫描:发现一条新变更,入队 CatalogTarget
    item = reg.lookup(parent)
    assert item is not None
    target = CatalogTarget(qualified_name=item.qualified_name, event_id="evt-1")
    assert target.state == CatalogTargetState.QUEUED

    # 管线触发
    target.transition(CatalogTargetState.PROCESSING)
    item_state = item.state  # 模拟管线推动 ConfigState
    target.transition(CatalogTargetState.DONE)

    # 验证最终状态
    assert target.state == CatalogTargetState.DONE
    assert item_state == ConfigState.DRAFT  # 管线尚未推进 ConfigState(本任务不涉及)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main([__file__, "-v"]))