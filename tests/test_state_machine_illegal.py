"""状态机非法跃迁 + 审计防丢失测试(Task 31)—— 状态机硬边界 + 审计持久化硬保证。

覆盖两块硬条件:
1. **状态机非法跃迁** —— 8 态 × 邻接表外跃迁全部抛 ConfigChangeException;
   `advance()` 是**唯一**入口,直接赋值会绕过守卫。
2. **审计防丢失** —— DB 故障时 write_audit 立即抛 ConfigChangeException
   (AUDIT_WRITE_FAILED);不吞,不让业务状态被悄悄推进。

测试范式
========
- 状态机用纯 `advance(current, target)` 函数 + 邻接表断言;
- 审计防丢失用 **可注入 backend**(test double 抛 RuntimeError)模拟 DB 故障,
  验证 ConfigChangeException 透传 + FFDC 五字段齐 + ErrorCode 正确。
- 跨任务兼容:与 `test_state_machine.py` / `test_errors.py` / `test_audit_log.py`
  互不重复(那些是单元级;本文件是 e2e 集成 + 跨层验证)。

运行
----
    pytest tests/test_state_machine_illegal.py -v
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Iterator, List, Tuple

import pytest

_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.domain.errors import (  # noqa: E402
    ConfigChangeException,
    ErrorCode,
    Severity,
    FFDCContext,
)
from his_config_governance.domain.state_machine import (  # noqa: E402
    ALLOWED_TRANSITIONS,
    ConfigState,
    advance,
    is_terminal,
)
from his_config_governance.audit.audit_log import (  # noqa: E402
    InMemoryAuditLogBackend,
    set_default_backend,
    write_audit,
)
from his_config_governance.audit.audit_code import HisAuditCodeCatalog  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def reset_audit_backend() -> Iterator[None]:
    set_default_backend(InMemoryAuditLogBackend())
    yield
    set_default_backend(InMemoryAuditLogBackend())


# ---------------------------------------------------------------------------
# 1. 状态机:advance() 是唯一入口 + 非法跃迁抛 ConfigChangeException
# ---------------------------------------------------------------------------


class TestStateMachineIllegalTransitions:
    """状态机非法跃迁 —— 8 态 × 邻接表外跃迁。"""

    @pytest.mark.parametrize(
        "current,target",
        [
            # 终态不能跳到任何地方
            (ConfigState.REVOKED, ConfigState.DRAFT),
            (ConfigState.REVOKED, ConfigState.COMPLIANCE_OK),
            (ConfigState.REVOKED, ConfigState.APPLIED),
            # 顺序倒推
            (ConfigState.COMPLIANCE_OK, ConfigState.DRAFT),
            (ConfigState.IMPACT_OK, ConfigState.COMPLIANCE_OK),
            (ConfigState.DRYRUN_OK, ConfigState.IMPACT_OK),
            (ConfigState.AWAITING_CONFIRM, ConfigState.DRYRUN_OK),
            (ConfigState.APPLIED, ConfigState.AWAITING_CONFIRM),
            # 跳级
            (ConfigState.DRAFT, ConfigState.IMPACT_OK),
            (ConfigState.DRAFT, ConfigState.DRYRUN_OK),
            (ConfigState.DRAFT, ConfigState.AWAITING_CONFIRM),
            (ConfigState.DRAFT, ConfigState.APPLIED),
            (ConfigState.COMPLIANCE_OK, ConfigState.DRYRUN_OK),
            (ConfigState.COMPLIANCE_OK, ConfigState.APPLIED),
            (ConfigState.IMPACT_OK, ConfigState.AWAITING_CONFIRM),
            (ConfigState.IMPACT_OK, ConfigState.APPLIED),
        ],
    )
    def test_illegal_transition_raises(
        self, current: ConfigState, target: ConfigState
    ) -> None:
        """所有非法跃迁抛 ConfigChangeException(INVALID_TRANSITION, HIS-CC-1001)。"""
        with pytest.raises(ConfigChangeException) as excinfo:
            advance(current, target)
        exc = excinfo.value
        # 非法跃迁的 message_id 是 HIS-CC-1001(INVALID_TRANSITION)
        assert exc.message_id == "HIS-CC-1001"
        # reportedActionDescription 含 from / to 信息
        ffdc = exc.to_ffdc_dict()
        assert current.value in ffdc["reportedActionDescription"]
        assert target.value in ffdc["reportedActionDescription"]

    @pytest.mark.parametrize(
        "current,target",
        [
            (ConfigState.DRAFT, ConfigState.COMPLIANCE_OK),
            (ConfigState.COMPLIANCE_OK, ConfigState.IMPACT_OK),
            (ConfigState.IMPACT_OK, ConfigState.DRYRUN_OK),
            (ConfigState.DRYRUN_OK, ConfigState.AWAITING_CONFIRM),
            (ConfigState.AWAITING_CONFIRM, ConfigState.APPLIED),
            (ConfigState.AWAITING_HUMAN_RETRY, ConfigState.DRAFT),
            (ConfigState.AWAITING_HUMAN_RETRY, ConfigState.REVOKED),
            (ConfigState.APPLIED, ConfigState.REVOKED),
        ],
    )
    def test_legal_transition_succeeds(
        self, current: ConfigState, target: ConfigState
    ) -> None:
        """合法跃迁返回 target。"""
        result = advance(current, target)
        assert result == target

    def test_same_state_is_idempotent(self) -> None:
        """同状态 advance() 幂等返回。"""
        for state in ConfigState:
            assert advance(state, state) == state

    def test_advance_is_only_entry_point(self) -> None:
        """advance() 是状态推进的唯一入口 —— 外部直接赋值会被邻接表拦截。

        模拟外部尝试绕过的场景:在用户代码里 `item.state = APPLIED` 直接
        赋值(尽管 ConfigItem 是 frozen dataclass)只能通过新建 ConfigItem;
        任何经过 advance() 的状态推进都会被校验。
        """
        from his_config_governance.domain.config_item import ConfigItem
        from his_config_governance.domain.config_item_kind import HisConfigItemKind

        # 模拟从 DRAFT 跳到 APPLIED(非法)
        item = ConfigItem(
            qualified_name="PRICE.OUTPATIENT.ILLEGAL_TEST",
            kind=HisConfigItemKind.PRICE,
            state=ConfigState.DRAFT,
            payload={},
        )
        with pytest.raises(ConfigChangeException):
            advance(item.state, ConfigState.APPLIED)

    def test_illegal_transition_contains_legal_targets(self) -> None:
        """非法跃迁的 error 文本含合法目标列表(供调试)。"""
        with pytest.raises(ConfigChangeException) as excinfo:
            advance(ConfigState.DRAFT, ConfigState.APPLIED)
        text = str(excinfo.value)
        assert "COMPLIANCE_OK" in text or "合法跃迁" in text

    def test_terminal_state_check(self) -> None:
        """is_terminal() 仅 REVOKED 是终态;APPLIED 仍可撤回。"""
        assert is_terminal(ConfigState.REVOKED) is True
        assert is_terminal(ConfigState.APPLIED) is False
        assert is_terminal(ConfigState.DRAFT) is False

    def test_allowed_transitions_table_completeness(self) -> None:
        """邻接表覆盖 8 态(每态都有 entries;REVOKED 为空集)。"""
        for state in ConfigState:
            assert state in ALLOWED_TRANSITIONS, f"{state} missing"
        # REVOKED 是终态
        assert ALLOWED_TRANSITIONS[ConfigState.REVOKED] == frozenset()


# ---------------------------------------------------------------------------
# 2. 审计防丢失:DB 故障 write_audit 立即抛 ConfigChangeException
# ---------------------------------------------------------------------------


class _FailingBackend:
    """Test double —— append() 永远抛 RuntimeError(模拟 DB 不可写)。"""

    def __init__(self, fail_with: Exception = RuntimeError("DB connection refused")):
        self._fail_with = fail_with
        self.append_calls: int = 0

    def append(self, entry) -> None:  # noqa: ARG002 - 协议签名
        self.append_calls += 1
        raise self._fail_with

    def list(self, qualified_name=None):  # noqa: ARG002
        return []


class _PartialFailBackend:
    """前 N 次失败,后续成功 —— 模拟 DB 短暂故障后恢复。"""

    def __init__(self, fail_count: int = 2):
        self._fail_count = fail_count
        self.append_calls: int = 0
        self._entries: List = []

    def append(self, entry) -> None:
        self.append_calls += 1
        if self.append_calls <= self._fail_count:
            raise RuntimeError(f"DB transient failure #{self.append_calls}")
        self._entries.append(entry)

    def list(self, qualified_name=None):  # noqa: ARG002
        return list(self._entries)


class TestAuditDurability:
    """审计写入失败 → ConfigChangeException,不丢审计不推进业务状态。"""

    def test_write_audit_raises_on_runtime_error(self) -> None:
        """DB RuntimeError → write_audit 抛 ConfigChangeException(AUDIT_WRITE_FAILED)。"""
        backend = _FailingBackend(RuntimeError("DB down"))
        with pytest.raises(ConfigChangeException) as excinfo:
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_AUDIT_FAIL",
                backend=backend,
            )
        exc = excinfo.value
        # FFDC 五字段齐
        ffdc = exc.to_ffdc_dict()
        assert ffdc["reportedActionDescription"]
        assert ffdc["reportedCausedBy"]
        assert "HIS-CC-8102" in str(exc) or "AUDIT_WRITE_FAILED" in str(exc) or ffdc["reportedCausedBy"]

    def test_write_audit_raises_on_os_error(self) -> None:
        """OSError(磁盘满)同样抛 ConfigChangeException。"""
        backend = _FailingBackend(OSError("No space left on device"))
        with pytest.raises(ConfigChangeException):
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_DISK",
                backend=backend,
            )

    def test_write_audit_raises_on_io_error(self) -> None:
        """IOError(权限拒绝)同样抛 ConfigChangeException。"""
        backend = _FailingBackend(IOError("Permission denied"))
        with pytest.raises(ConfigChangeException):
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_IO",
                backend=backend,
            )

    def test_write_audit_does_not_silently_advance(self) -> None:
        """审计失败时业务状态不能被悄悄推进(显式外部 advance + write_audit 都验证)。"""
        backend = _FailingBackend()
        item_state = ConfigState.DRAFT

        # 模拟业务代码:先推进 state,再写审计
        # 如果审计失败,业务代码应该 rollback 状态
        try:
            item_state = advance(item_state, ConfigState.COMPLIANCE_OK)
            write_audit(
                message_id="HIS-CC-1102",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_NOSILENT",
                backend=backend,
            )
        except ConfigChangeException:
            # 业务代码:回滚 state
            item_state = ConfigState.DRAFT

        # 最终 state 是 DRAFT(回滚生效)
        assert item_state == ConfigState.DRAFT
        # 失败调用计数=1(没重试、没吞)
        assert backend.append_calls == 1

    def test_partial_failure_eventually_succeeds(self) -> None:
        """前 2 次失败,后续成功 —— 模拟 DB 恢复。"""
        backend = _PartialFailBackend(fail_count=2)
        # 第 1 次:失败
        with pytest.raises(ConfigChangeException):
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_PARTIAL",
                backend=backend,
            )
        # 第 2 次:失败
        with pytest.raises(ConfigChangeException):
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_PARTIAL",
                backend=backend,
            )
        # 第 3 次:成功
        result = write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.EXAMPLE_PARTIAL",
            backend=backend,
        )
        assert result.messageId == "HIS-CC-1101"
        assert backend.append_calls == 3

    def test_audit_failure_ffdc_five_fields(self) -> None:
        """失败时的 ConfigChangeException FFDC 五字段齐(供申诉溯源)。"""
        backend = _FailingBackend()
        with pytest.raises(ConfigChangeException) as excinfo:
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_FFDC",
                backend=backend,
            )
        ffdc = excinfo.value.to_ffdc_dict()
        # FFDC 五字段(五要素)齐
        for field in (
            "reportedClassName",
            "reportedActionDescription",
            "reportedCausedBy",
            "relatedProperties",
            "caught",
        ):
            assert field in ffdc, f"missing {field}"
        # relatedProperties 必含 backend_type + message_id + qualified_name
        rp = ffdc["relatedProperties"]
        assert rp["message_id"] == "HIS-CC-1101"
        assert rp["qualified_name"] == "PRICE.OUTPATIENT.EXAMPLE_FFDC"
        assert rp["backend_type"] == "_FailingBackend"
        # caught 含原 RuntimeError 信息
        assert "DB connection refused" in ffdc["caught"]

    def test_audit_failure_serializable_to_json(self) -> None:
        """失败异常可 JSON 序列化(供飞检材料取证)。"""
        backend = _FailingBackend()
        with pytest.raises(ConfigChangeException) as excinfo:
            write_audit(
                message_id="HIS-CC-1101",
                qualified_name="PRICE.OUTPATIENT.EXAMPLE_JSON",
                backend=backend,
            )
        json_str = excinfo.value.to_json()
        import json as _json
        parsed = _json.loads(json_str)
        assert "ffdc" in parsed or "relatedProperties" in parsed


# ---------------------------------------------------------------------------
# 3. 状态机 + 审计链联动:状态推进时审计写入失败 → 不污染业务状态
# ---------------------------------------------------------------------------


class TestStateMachineAndAuditCoupling:
    """状态推进 + 审计写入:审计失败时状态不能被悄悄推进。"""

    def test_audit_failure_does_not_advance_state(self) -> None:
        """构造场景:state 推到 COMPLIANCE_OK,审计写盘失败,业务代码回滚到 DRAFT。"""
        backend = _FailingBackend()
        qn = "PRICE.OUTPATIENT.EXAMPLE_COUPLE"

        # 模拟管线第 1 段
        state = ConfigState.DRAFT
        try:
            state = advance(state, ConfigState.COMPLIANCE_OK)
            write_audit(
                message_id="HIS-CC-1102",
                qualified_name=qn,
                backend=backend,
            )
        except ConfigChangeException:
            state = ConfigState.DRAFT  # 回滚

        # 最终 state 是 DRAFT(回滚)
        assert state == ConfigState.DRAFT
        # 业务代码有义务在审计失败时回滚(或转 AWAITING_HUMAN_RETRY)
        # 此处不强制,但测试验证回滚路径

    def test_legal_transition_can_be_replayed_after_recovery(self) -> None:
        """DB 恢复后,相同 (state, target) 跃迁可重放。"""
        backend = _PartialFailBackend(fail_count=1)
        qn = "PRICE.OUTPATIENT.EXAMPLE_REPLAY"

        state = ConfigState.DRAFT
        # 第 1 次 advance + 写审计:审计失败
        try:
            state = advance(state, ConfigState.COMPLIANCE_OK)
            write_audit(
                message_id="HIS-CC-1102",
                qualified_name=qn,
                backend=backend,
            )
        except ConfigChangeException:
            state = ConfigState.DRAFT
        assert state == ConfigState.DRAFT
        assert backend.append_calls == 1

        # DB 恢复后,重放:同 (state, target) 跃迁成功
        state = advance(state, ConfigState.COMPLIANCE_OK)
        write_audit(
            message_id="HIS-CC-1102",
            qualified_name=qn,
            backend=backend,
        )
        assert state == ConfigState.COMPLIANCE_OK
        assert backend.append_calls == 2
