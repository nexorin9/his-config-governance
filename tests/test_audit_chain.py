"""测试审计链 —— `HisAuditCode` 目录 + `audit_log` 服务。

覆盖点:
1. **目录 ≥40 条 + messageId 唯一**:整个 `HisAuditCodeCatalog` 无重复。
2. **五要素齐**:每条 code 含 messageId/severity/message/systemAction/userAction。
3. **写入失败升 ConfigChangeException**:后端 RuntimeError/OSError 一律转异常。
4. **按 qualified_name 过滤**:`tail_audit` / `get_audit_chain` / `export_audit_json`。
5. **messageId 格式校验**:非法格式拒绝写入。
6. **敏感字段脱敏**:patient_id / token / 身份证 等不出现在 properties 里。
7. **编号空间对齐**:`audit_code_for_message_id` 反查成功。
8. **目录补全**:`write_audit(message_id=...)` 自动从目录拉 systemAction/userAction。
9. **优先级**:显式值覆盖目录补全。
10. **跨 catalog 兼容**:同一编号空间(`ErrorCode` 与 `HisAuditCode` 同一正则)。
11. **启动期自检**:`startup_self_check()` 正常时不抛。
12. **后端替换**:`set_default_backend` 切换后立即生效。
13. **JSON 序列化**:`export_audit_json` 输出可解析且字段齐。
14. **可溯源**:与开放元数据治理框架 AuditCode 五要素字段名一致。
"""

from __future__ import annotations

import json
import re

import pytest

from his_config_governance.audit import (
    AuditEntry,
    HisAuditCode,
    HisAuditCodeCatalog,
    InMemoryAuditLogBackend,
    all_codes,
    assert_unique_codes,
    audit_code_for_message_id,
    codes_by_event_type,
    codes_by_severity,
    export_audit_json,
    get_audit_chain,
    reset_default_backend,
    set_default_backend,
    startup_self_check,
    tail_audit,
    write_audit,
)
from his_config_governance.audit.audit_code import HisAuditCodeCatalog as Catalog
from his_config_governance.domain import ConfigChangeException, ErrorCode, Severity


# ----- fixtures -----

@pytest.fixture(autouse=True)
def _isolate_backend():
    """每个测试前重置默认后端 —— 避免测试间状态污染。"""
    reset_default_backend()
    yield
    reset_default_backend()


# ===== 1. 目录 ≥40 条 + messageId 唯一 =====


def test_catalog_has_at_least_40_codes():
    codes = all_codes()
    assert len(codes) >= 40, f"audit catalog must contain ≥40 codes, got {len(codes)}"


def test_catalog_message_id_unique():
    # 不抛即通过
    assert_unique_codes()


def test_catalog_message_id_format():
    pattern = re.compile(r"^HIS-CC-\d{4}$")
    for c in all_codes():
        assert pattern.match(c.messageId), f"invalid messageId format: {c.messageId}"


def test_catalog_severity_in_enum():
    valid = {s.value for s in Severity}
    for c in all_codes():
        assert c.severity in valid, f"unknown severity: {c.severity} for {c.messageId}"


def test_catalog_no_duplicate_message_id_after_removal():
    seen = set()
    for c in HisAuditCodeCatalog:
        assert c.messageId not in seen, f"duplicate messageId: {c.messageId}"
        seen.add(c.messageId)


# ===== 2. 五要素齐 =====


def test_each_code_has_five_fields():
    for c in all_codes():
        d = c.to_dict()
        assert set(d.keys()) == {"messageId", "severity", "message", "systemAction", "userAction"}
        assert d["messageId"], "messageId empty"
        assert d["severity"], "severity empty"
        assert d["message"], "message empty"
        assert d["systemAction"], "systemAction empty"
        assert d["userAction"], "userAction empty"


def test_audit_entry_to_dict_five_fields():
    entry = AuditEntry(
        event_id="evt-1",
        parent_event_id=None,
        qualified_name="PRICE.OUTPATIENT.ABC",
        messageId="HIS-CC-1101",
        severity="INFO",
        message="ConfigItem 已登记入类型注册中心",
        systemAction="在 ItemRegistry 创建一条记录",
        userAction="信息科可反查",
        occurred_at="2026-08-14T00:00:00+00:00",
        properties={},
    )
    d = entry.to_dict()
    assert d["event_id"] == "evt-1"
    assert d["messageId"] == "HIS-CC-1101"
    assert d["severity"] == "INFO"


# ===== 3. 写入失败升 ConfigChangeException =====


def test_write_audit_backend_failure_raises():
    """后端 append 抛 RuntimeError 必须升 ConfigChangeException,不静默。"""

    class FailingBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("simulated DB outage")

    set_default_backend(FailingBackend())
    with pytest.raises(ConfigChangeException) as exc_info:
        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.ABC",
        )
    assert exc_info.value.error_code == ErrorCode.AUDIT_WRITE_FAILED
    assert "DB outage" in str(exc_info.value.caused_by)


def test_write_audit_backend_oserror_raises():
    """OSError / IOError 同样升 ConfigChangeException。"""

    class FailingBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise OSError("disk full")

    set_default_backend(FailingBackend())
    with pytest.raises(ConfigChangeException) as exc_info:
        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.ABC",
        )
    assert exc_info.value.error_code == ErrorCode.AUDIT_WRITE_FAILED


def test_write_audit_invalid_message_id_format_raises():
    """messageId 不符合 HIS-CC-NNNN 模式拒绝写入。"""
    with pytest.raises(ConfigChangeException) as exc_info:
        write_audit(
            message_id="INVALID-CODE-001",
            qualified_name="PRICE.OUTPATIENT.ABC",
        )
    assert exc_info.value.error_code == ErrorCode.AUDIT_WRITE_FAILED


def test_write_audit_non_string_message_id_raises():
    """messageId 不是字符串拒绝写入。"""
    with pytest.raises(ConfigChangeException) as exc_info:
        write_audit(
            message_id=12345,  # type: ignore[arg-type]
            qualified_name="PRICE.OUTPATIENT.ABC",
        )
    assert exc_info.value.error_code == ErrorCode.AUDIT_WRITE_FAILED


# ===== 4. 按 qualified_name 过滤 =====


def test_tail_audit_filter_by_qualified_name():
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.A001")
    write_audit("HIS-CC-1102", "PRICE.OUTPATIENT.A001")
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.B002")
    write_audit("HIS-CC-1101", "MAPPING.INSUR.A001")

    a001 = tail_audit(limit=100, qualified_name="PRICE.OUTPATIENT.A001")
    assert len(a001) == 2
    assert all(e.qualified_name == "PRICE.OUTPATIENT.A001" for e in a001)


def test_tail_audit_limit_returns_latest_n():
    for i in range(5):
        write_audit("HIS-CC-1101", f"PRICE.{i:03d}")
    latest_3 = tail_audit(limit=3)
    assert len(latest_3) == 3
    # 按时间升序;最后三条应该是 002, 003, 004
    qualified_names = [e.qualified_name for e in latest_3]
    assert qualified_names[-1] == "PRICE.004"


def test_tail_audit_limit_zero_raises():
    with pytest.raises(ConfigChangeException):
        tail_audit(limit=0)


def test_get_audit_chain_returns_full_chain():
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    write_audit("HIS-CC-1102", "PRICE.OUTPATIENT.ABC")
    write_audit("HIS-CC-1103", "PRICE.OUTPATIENT.ABC")
    chain = get_audit_chain("PRICE.OUTPATIENT.ABC")
    assert len(chain) == 3


def test_export_audit_json_structure():
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    write_audit("HIS-CC-1102", "PRICE.OUTPATIENT.ABC")
    raw = export_audit_json("PRICE.OUTPATIENT.ABC")
    parsed = json.loads(raw)
    assert parsed["qualified_name"] == "PRICE.OUTPATIENT.ABC"
    assert parsed["entry_count"] == 2
    assert isinstance(parsed["entries"], list)
    assert len(parsed["entries"]) == 2


def test_export_audit_json_empty_returns_zero():
    raw = export_audit_json("PRICE.OUTPATIENT.NONEXISTENT")
    parsed = json.loads(raw)
    assert parsed["entry_count"] == 0
    assert parsed["entries"] == []


# ===== 5. 编号空间对齐 =====


def test_audit_code_for_message_id_lookup():
    entry = audit_code_for_message_id("HIS-CC-1101")
    assert entry is not None
    assert entry.messageId == "HIS-CC-1101"


def test_audit_code_for_unknown_message_id_returns_none():
    # 异常编号(1xxx 在 ErrorCode 而不在 HisAuditCode)返回 None
    assert audit_code_for_message_id("HIS-CC-1001") is None


def test_audit_code_for_fully_unknown_returns_none():
    assert audit_code_for_message_id("HIS-CC-9999") is None


# ===== 6. 敏感字段脱敏 =====


def test_write_audit_redacts_sensitive_properties():
    write_audit(
        "HIS-CC-1101",
        "PRICE.OUTPATIENT.ABC",
        properties={
            "patient_id": "P12345",
            "patient_name": "张三",
            "access_token": "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.xxx",
            "unit_price": 100,
        },
    )
    chain = get_audit_chain("PRICE.OUTPATIENT.ABC")
    assert len(chain) == 1
    props = chain[0].properties
    assert props["patient_id"] == "[REDACTED]"
    assert props["patient_name"] == "[REDACTED]"
    assert props["access_token"] == "[REDACTED]"
    assert props["unit_price"] == 100  # 非敏感字段保留


def test_write_audit_redacts_id_card_in_value():
    write_audit(
        "HIS-CC-1101",
        "PRICE.OUTPATIENT.ABC",
        properties={"note": "patient id 110101199003078812 已登记"},
    )
    chain = get_audit_chain("PRICE.OUTPATIENT.ABC")
    assert chain[0].properties["note"] == "[REDACTED]"


# ===== 7. 目录补全 =====


def test_write_audit_fills_message_from_catalog():
    entry = write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    # message / systemAction / userAction 应自动从目录补全
    assert "类型注册中心" in entry.message
    assert entry.systemAction  # 非空
    assert entry.userAction


def test_write_audit_fills_severity_from_catalog():
    # HIS-CC-1101 的 severity 目录中是 INFO
    entry = write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    assert entry.severity == "INFO"


def test_write_audit_explicit_value_overrides_catalog():
    entry = write_audit(
        "HIS-CC-1101",
        "PRICE.OUTPATIENT.ABC",
        message="自定义消息",
        system_action="自定义系统动作",
        user_action="自定义用户动作",
    )
    assert entry.message == "自定义消息"
    assert entry.systemAction == "自定义系统动作"
    assert entry.userAction == "自定义用户动作"


def test_write_audit_errorcode_compat():
    """同编号空间:写一条 ErrorCode 编号(如异常路径)的审计。"""
    entry = write_audit("HIS-CC-1001", "PRICE.OUTPATIENT.ABC")
    # ErrorCode.INVALID_TRANSITION 的 summary 是 "状态机非法跃迁"
    assert entry.message  # 不空
    assert entry.severity == Severity.BLOCKER.value


# ===== 8. 启动期自检 =====


def test_startup_self_check_passes():
    # 正常目录
    startup_self_check()


def test_startup_self_check_raises_on_duplicate():
    # 临时注入一条重复 messageId —— 通过 setattr 注入 catalog 不容易,
    # 这里直接测 assert_unique_codes 的 ValueError 路径
    import his_config_governance.audit.audit_log as al
    original = al.assert_unique_codes

    def bad():
        raise ValueError("simulated duplicate")

    al.assert_unique_codes = bad
    try:
        with pytest.raises(ConfigChangeException) as exc_info:
            startup_self_check()
        assert exc_info.value.error_code == ErrorCode.AUDIT_WRITE_FAILED
    finally:
        al.assert_unique_codes = original


# ===== 9. 后端替换 =====


def test_set_default_backend_takes_effect():
    class CustomBackend(InMemoryAuditLogBackend):
        pass

    custom = CustomBackend()
    set_default_backend(custom)
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    # 自定义后端应收到这条 entry
    assert len(custom) == 1
    # reset 后回到内存后端
    reset_default_backend()
    write_audit("HIS-CC-1102", "PRICE.OUTPATIENT.ABC")
    # custom 仍只有 1 条 —— 证明 reset 切回了新实例
    assert len(custom) == 1


def test_explicit_backend_arg_overrides_default():
    class CustomBackend(InMemoryAuditLogBackend):
        pass

    custom = CustomBackend()
    write_audit(
        "HIS-CC-1101",
        "PRICE.OUTPATIENT.ABC",
        backend=custom,
    )
    assert len(custom) == 1


# ===== 10. codes_by_* 检索 =====


def test_codes_by_severity():
    infos = codes_by_severity("INFO")
    assert len(infos) >= 5
    assert all(c.severity == "INFO" for c in infos)


def test_codes_by_event_type_state():
    state_codes = codes_by_event_type("state")
    assert len(state_codes) >= 5
    assert all(c.messageId.startswith("HIS-CC-11") for c in state_codes)


def test_codes_by_event_type_unknown():
    assert codes_by_event_type("nonexistent_event_type") == []


def test_codes_by_event_type_compliance():
    codes = codes_by_event_type("compliance")
    assert all(c.messageId.startswith("HIS-CC-21") for c in codes)


# ===== 11. JSON 序列化 =====


def test_audit_entry_to_json_roundtrip():
    entry = write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    raw = entry.to_json()
    parsed = json.loads(raw)
    assert parsed["messageId"] == "HIS-CC-1101"
    assert parsed["qualified_name"] == "PRICE.OUTPATIENT.ABC"


# ===== 12. 与开放元数据治理框架 AuditCode 五要素字段名一致 =====


def test_five_fields_open_metadata_alignment():
    """`messageId` / `severity` / `message` / `systemAction` / `userAction` 字段名与
    开放元数据治理框架 AuditCode 对齐(开放元数据治理框架使用 messageId / severity /
    message / systemAction / userAction 五要素)。
    """
    expected = {"messageId", "severity", "message", "systemAction", "userAction"}
    for c in all_codes():
        assert set(c.to_dict().keys()) == expected


# ===== 13. 审计链无 messageId 重复(跨条目) =====


def test_audit_chain_message_id_unique_across_entries():
    """同 messageId 可多次写(目录内编号唯一即可,跨条目 messageId 可重复)。"""
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    chain = get_audit_chain("PRICE.OUTPATIENT.ABC")
    assert len(chain) == 2
    assert all(e.messageId == "HIS-CC-1101" for e in chain)
    # event_id 不同
    assert chain[0].event_id != chain[1].event_id


def test_catalog_message_ids_compatible_with_errorcode_namespace():
    """`HisAuditCode` 与 `ErrorCode` 不冲突(ErrorCode 用 1xxx 异常段,审计用 11xx+)。"""
    audit_ids = {c.messageId for c in all_codes()}
    for ec in ErrorCode:
        # 1xxx 异常段不与审计 11xx 重叠(前者 1001~1099,后者 1101~)
        assert ec.message_id not in audit_ids, (
            f"ErrorCode {ec.name} collides with HisAuditCode: {ec.message_id}"
        )


# ===== 14. parent_event_id 链接 =====


def test_parent_event_id_chain():
    e1 = write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    e2 = write_audit(
        "HIS-CC-1102",
        "PRICE.OUTPATIENT.ABC",
        parent_event_id=e1.event_id,
    )
    assert e2.parent_event_id == e1.event_id


def test_parent_event_id_none_for_chain_head():
    entry = write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.ABC")
    assert entry.parent_event_id is None


# ===== 15. tail 与 chain 一致性 =====


def test_tail_audit_matches_chain_for_filter():
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.A001")
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.B002")
    write_audit("HIS-CC-1101", "PRICE.OUTPATIENT.A001")

    chain_a = get_audit_chain("PRICE.OUTPATIENT.A001")
    tail_a = tail_audit(limit=100, qualified_name="PRICE.OUTPATIENT.A001")
    assert [e.event_id for e in chain_a] == [e.event_id for e in tail_a]


# ===== 16. HisAuditCode dataclass 五要素 =====


def test_his_audit_code_dataclass():
    code = HisAuditCode(
        messageId="HIS-CC-TEST",
        severity="INFO",
        message="test",
        systemAction="sa",
        userAction="ua",
    )
    assert code.messageId == "HIS-CC-TEST"
    assert code.to_dict()["messageId"] == "HIS-CC-TEST"


def test_catalog_enum_access():
    c = Catalog.STATE_DRAFT_REGISTERED
    assert c.messageId == "HIS-CC-1101"
    assert isinstance(c.code, HisAuditCode)
    assert c.code.messageId == "HIS-CC-1101"
