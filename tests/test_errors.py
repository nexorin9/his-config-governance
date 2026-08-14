"""测试 FFDC 错误体系 —— `ConfigChangeException` + `ErrorCode` + redact 脱敏。

覆盖点:
1. **FFDC 五字段齐**:`to_ffdc_dict()` 必须返回与开放元数据治理框架对齐的五字段。
2. **JSON 可序列化**:`to_json()` 必须严格 JSON 兼容,可往返解析。
3. **ErrorCode 编号唯一**:整个枚举无 messageId 重复,编号符合 HIS-CC-NNNN 模式。
4. **不泄露敏感字段**:patient_id / token / 身份证 / 手机号 / password 均被脱敏。
5. **兼容旧用法**:`ConfigChangeException(message=...)` 仍可工作并归类到 INVALID_TRANSITION。
6. **with_extra()**:返回新异常,不影响原异常 immutability。
7. **嵌套字典脱敏**:递归脱敏嵌套 dict / list。
8. **构造校验**:非 ErrorCode 类型被拒。
9. **caught 字段**:原始异常被字符串化,Exception 文本可控。
10. **复用兼容**:`state_machine.advance()` 抛出的异常能被新版接口读取 FFDC。
"""

from __future__ import annotations

import json
import re

import pytest

from his_config_governance.domain import (
    ALLOWED_TRANSITIONS,
    ConfigChangeException,
    ConfigState,
    ErrorCode,
    Severity,
    advance,
)
from his_config_governance.domain.errors import FFDCContext, redact


# ===== 1. FFDC 五字段齐 =====


def test_ffdc_five_fields_complete():
    exc = ConfigChangeException(
        action="compliance stage on PRICE item",
        code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
        properties={"qualified_name": "PRICE.OUTPATIENT.ABC", "field": "unit_price"},
    )
    d = exc.to_ffdc_dict()
    assert set(d.keys()) == {
        "reportedClassName",
        "reportedActionDescription",
        "reportedCausedBy",
        "relatedProperties",
        "caught",
    }


def test_ffdc_field_values_are_correct():
    exc = ConfigChangeException(
        action="apply stage on MAPPING item",
        code=ErrorCode.APPLY_PERMISSION_DENIED,
        properties={"qualified_name": "MAPPING.INSUR.A001"},
        caused_by=PermissionError("403"),
    )
    d = exc.to_ffdc_dict()
    assert d["reportedClassName"] == "ConfigChangeException"
    assert d["reportedActionDescription"] == "apply stage on MAPPING item"
    assert d["reportedCausedBy"] == "HIS-CC-6002"
    assert d["relatedProperties"]["qualified_name"] == "MAPPING.INSUR.A001"
    assert d["caught"] == "PermissionError: 403"


# ===== 2. JSON 可序列化 =====


def test_to_json_roundtrip():
    exc = ConfigChangeException(
        action="impact stage cycle detected",
        code=ErrorCode.IMPACT_CYCLE_DETECTED,
        properties={"qualified_name": "BUNDLE.OUTPATIENT.B001"},
    )
    raw = exc.to_json()
    parsed = json.loads(raw)
    assert isinstance(parsed, dict)
    assert "reportedClassName" in parsed
    assert "relatedProperties" in parsed
    # 没有 set / Exception 对象
    json.loads(raw)  # 二次解析仍成功


def test_to_json_failed_raises_ffdc_serialization_failed():
    """构造一个不可序列化的 properties 路径 —— 直接验证错误兜底。"""
    exc = ConfigChangeException(action="x", code=ErrorCode.INTERNAL_ERROR)
    # 通过构造一个临时对象,使其 .to_json 抛异常
    class Broken:
        def __str__(self):
            raise RuntimeError("nope")

        # 让它成为不可序列化对象
        def __iter__(self):
            raise TypeError("not iterable")

    # 重新构造一个 properties 含不可 JSON 序列化的对象
    with pytest.raises(ConfigChangeException) as info:
        ConfigChangeException(
            action="serialize",
            code=ErrorCode.INTERNAL_ERROR,
            properties={"bad": Broken()},  # type: ignore[arg-type]
        ).to_json()
    # 失败时抛 FFDC_SERIALIZATION_FAILED
    assert info.value.error_code is ErrorCode.FFDC_SERIALIZATION_FAILED


# ===== 3. ErrorCode 编号唯一 =====


def test_error_code_message_id_unique():
    seen = set()
    for ec in ErrorCode:
        assert ec.message_id not in seen, f"重复编号: {ec.message_id}"
        seen.add(ec.message_id)


def test_error_code_format():
    """所有 messageId 必须严格匹配 `HIS-CC-NNNN` 四位数字。"""
    pattern = re.compile(r"^HIS-CC-\d{4}$")
    for ec in ErrorCode:
        assert pattern.match(ec.message_id), f"非法编号: {ec.message_id}"


def test_error_code_severity_valid():
    for ec in ErrorCode:
        assert isinstance(ec.severity, Severity)


def test_error_code_property_alias():
    assert ErrorCode.INVALID_TRANSITION.code == "HIS-CC-1001"


# ===== 4. 不泄露敏感字段 =====


def test_redact_password_field():
    props = {"password": "supersecret123"}
    out = redact(props)
    assert out["password"] == "[REDACTED]"


def test_redact_token_field_case_insensitive():
    props = {"Access_Token": "abcd", "AUTH": "Bearer xyz"}
    out = redact(props)
    assert out["Access_Token"] == "[REDACTED]"
    assert out["AUTH"] == "[REDACTED]"


def test_redact_patient_id_field():
    props = {"patient_id": "P123456"}
    out = redact(props)
    assert out["patient_id"] == "[REDACTED]"


def test_redact_id_card_in_value():
    """身份证号出现在 value 内也要打码。"""
    props = {"note": "患者 11010519900101001X 已出院"}
    out = redact(props)
    assert out["note"] == "[REDACTED]"


def test_redact_phone_in_value():
    props = {"note": "联系电话 13800138000"}
    out = redact(props)
    assert out["note"] == "[REDACTED]"


def test_redact_bearer_token_in_value():
    props = {"note": "Authorization: Bearer abcdefghijklmnopqrst"}
    out = redact(props)
    assert out["note"] == "[REDACTED]"


def test_redact_keeps_normal_fields():
    props = {"qualified_name": "PRICE.OUTPATIENT.ABC", "event_id": "evt-0001"}
    out = redact(props)
    assert out == props


def test_redact_nested_dict():
    props = {"outer": {"patient_id": "P001", "item": "ok"}, "list_key": [{"auth": "x"}]}
    out = redact(props)
    assert out["outer"]["patient_id"] == "[REDACTED]"
    assert out["outer"]["item"] == "ok"
    assert out["list_key"][0]["auth"] == "[REDACTED]"


def test_config_change_exception_redacts_properties():
    """通过异常构造路径自动脱敏。"""
    exc = ConfigChangeException(
        action="compliance",
        code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
        properties={"patient_id": "P001", "qualified_name": "PRICE.X"},
    )
    p = exc.properties
    assert p["patient_id"] == "[REDACTED]"
    assert p["qualified_name"] == "PRICE.X"


# ===== 4b. 短模式不误伤合法键(regression) =====


def test_redact_short_ssn_pattern_does_not_match_substring():
    """`ssn` 是 3 字符短模式,必须用 word boundary —— 否则会误伤
    `reportedClassName` / `className` 等合法字段名。

    回归点:Task 9 报告导出时 FFDC.reportedClassName 被误脱敏为
    `[REDACTED]`,飞检 / 医保拒付申诉材料丢关键信息。修复后:
    - `"reportedClassName"`:不应被脱敏(子串 ssn 在 className 段,无 boundary)
    - `"ssn"`:应被脱敏(独立键名,boundary 命中)
    - `"user_ssn"`:应被脱敏(下划线边界命中)
    """
    # 子串 ssn 不在 boundary -> 保留
    out = redact({"reportedClassName": "X", "className": "Y", "ClassName": "Z"})
    assert out["reportedClassName"] == "X"
    assert out["className"] == "Y"
    assert out["ClassName"] == "Z"

    # 独立键名 -> 脱敏
    out = redact({"ssn": "123-45-6789"})
    assert out["ssn"] == "[REDACTED]"

    # 下划线边界 -> 脱敏
    out = redact({"user_ssn": "123-45-6789", "patient_mrn": "M001"})
    assert out["user_ssn"] == "[REDACTED]"
    assert out["patient_mrn"] == "[REDACTED]"


# ===== 5. 兼容旧用法 =====


def test_compat_legacy_message_only():
    """旧用法 `ConfigChangeException('xxx')` 必须仍可工作。"""
    exc = ConfigChangeException("unknown transition")
    assert exc.message_id == "HIS-CC-1001"
    assert exc.error_code is ErrorCode.INVALID_TRANSITION
    assert exc.action == "unknown transition"
    d = exc.to_ffdc_dict()
    assert d["reportedActionDescription"] == "unknown transition"


def test_compat_kwargs_message_only():
    exc = ConfigChangeException(message="bad state")
    assert exc.error_code is ErrorCode.INVALID_TRANSITION


# ===== 6. with_extra() =====


def test_with_extra_returns_new_exception():
    exc = ConfigChangeException(
        action="x",
        code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
        properties={"a": 1},
    )
    new_exc = exc.with_extra(b=2, c=3)
    assert new_exc is not exc
    assert new_exc.properties["a"] == 1
    assert new_exc.properties["b"] == 2
    assert new_exc.properties["c"] == 3
    # 原异常未受影响
    assert "b" not in exc.properties


def test_with_extra_does_not_mutate_original():
    exc = ConfigChangeException(
        action="x",
        code=ErrorCode.IMPACT_EMPTY,
        properties={"qualified_name": "X"},
    )
    exc_snapshot = exc.to_ffdc_dict()
    _ = exc.with_extra(new="value")
    assert exc.to_ffdc_dict() == exc_snapshot


# ===== 7. 构造校验 =====


def test_non_error_code_rejected():
    with pytest.raises(TypeError):
        ConfigChangeException(action="x", code="HIS-CC-0001")  # type: ignore[arg-type]


def test_empty_action_falls_back_to_summary():
    """action 为 None 时回落到 ErrorCode.summary。"""
    exc = ConfigChangeException(action=None, code=ErrorCode.AUDIT_WRITE_FAILED)
    assert exc.action == ErrorCode.AUDIT_WRITE_FAILED.summary


# ===== 8. caught 字段 =====


def test_caught_exception_stringified():
    original = RuntimeError("boom")
    exc = ConfigChangeException(
        action="z", code=ErrorCode.DRYRUN_FETCH_FAILED, caused_by=original
    )
    assert exc.caused_by is original
    assert exc.to_ffdc_dict()["caught"] == "RuntimeError: boom"


def test_no_caught_exception_clears_field():
    exc = ConfigChangeException(action="z", code=ErrorCode.INTERNAL_ERROR)
    assert exc.to_ffdc_dict()["caught"] is None


# ===== 9. state_machine 兼容 =====


def test_state_machine_advance_compat_raises_ffdc_exception():
    """`state_machine.advance()` 抛出的异常必须是新版 FFDC 异常。"""
    with pytest.raises(ConfigChangeException) as info:
        advance(ConfigState.DRAFT, ConfigState.APPLIED)
    d = info.value.to_ffdc_dict()
    assert d["reportedCausedBy"] == "HIS-CC-1001"
    assert d["reportedClassName"] == "ConfigChangeException"


# ===== 10. ErrorCode 集合标准 =====


def test_error_codes_cover_core_lifecycle():
    """核心错误码必须存在 —— 治理管线全依赖。"""
    must_exist = {
        ErrorCode.INVALID_TRANSITION,
        ErrorCode.COMPLIANCE_RULE_BLOCKER,
        ErrorCode.IMPACT_CYCLE_DETECTED,
        ErrorCode.DRYRUN_FETCH_FAILED,
        ErrorCode.CONFIRM_NOT_PENDING,
        ErrorCode.APPLY_RETRY_EXHAUSTED,
        ErrorCode.AUDIT_WRITE_FAILED,
        ErrorCode.AUDIT_CHAIN_BROKEN,
        ErrorCode.HIS_INTERFACE_UNREACHABLE,
    }
    # 至少这些都必须存在（用 messageId 比较,避免 enum 引用失效）
    codes = {ec.message_id for ec in ErrorCode}
    for ec in must_exist:
        assert ec.message_id in codes


def test_allowed_transitions_intact():
    """升级错误体系不影响状态机邻接表。Task 23 增加 AWAITING_HUMAN_RETRY 7/8 态。"""
    assert ALLOWED_TRANSITIONS[ConfigState.DRAFT] == frozenset(
        {
            ConfigState.COMPLIANCE_OK,
            ConfigState.AWAITING_HUMAN_RETRY,
            ConfigState.REVOKED,
        }
    )
    assert ALLOWED_TRANSITIONS[ConfigState.APPLIED] == frozenset(
        {ConfigState.REVOKED, ConfigState.AWAITING_HUMAN_RETRY}
    )


def test_ffdc_context_to_dict_keys():
    ctx = FFDCContext(
        class_name="X",
        action_description="y",
        caused_by="HIS-CC-1001",
        properties={"a": 1},
        caught_exception="oops",
    )
    d = ctx.to_dict()
    assert d["reportedClassName"] == "X"
    assert d["reportedActionDescription"] == "y"
    assert d["reportedCausedBy"] == "HIS-CC-1001"
    assert d["relatedProperties"] == {"a": 1}
    assert d["caught"] == "oops"


def test_repr_includes_message_id():
    exc = ConfigChangeException(action="x", code=ErrorCode.INTERNAL_ERROR)
    r = repr(exc)
    assert "HIS-CC-1099" in r
    assert "ConfigChangeException" in r
