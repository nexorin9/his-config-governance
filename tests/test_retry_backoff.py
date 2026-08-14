"""Task 23 测试套件 —— 重试退避 + AWAITING_HUMAN_RETRY 升级流程。

覆盖范围:
1. `RetryPolicy` 公式 / jitter / 封顶边界
2. `backoff_delay(attempt, policy)` 退避时间断言(`min(base * 2^attempt, max_delay) + jitter`)
3. `retry_with_backoff` 成功 / 重试 / 耗尽 / 回调隔离 / sleep 注入
4. `apply_escalation` —— ConfigItem.state 推到 AWAITING_HUMAN_RETRY 的单一入口
5. `ConfigChangeAuditor.apply_human_escalation` —— 注册表回写 + CatalogTarget FAILED + 审计
6. `ConfigChangeAuditor.human_retry` —— 推回 DRAFT + 重新跑管线
7. `ConfigChangeAuditor.human_skip` —— 推 REVOKED + 审计带 user
8. CLI `retry` / `skip` 子命令 e2e
9. 状态机邻接表扩展 —— AWAITING_HUMAN_RETRY 合法跃迁
"""

from __future__ import annotations

import json
import random
import threading
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

from his_config_governance.audit.audit_log import (
    InMemoryAuditLogBackend,
    reset_default_backend,
    set_default_backend,
    write_audit,
)
from his_config_governance.cli.main import cli
from his_config_governance.cli.runtime import build_default_runtime, reset_runtime
from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import (
    ALLOWED_TRANSITIONS,
    ConfigState,
    advance,
    is_terminal,
)
from his_config_governance.pipeline.pipeline_connector import (
    ConfigChangePipeline,
    PipelineRunResult,
    SequentialConfigChangePipeline,
)
from his_config_governance.registry.catalog_target import (
    CatalogTarget,
    CatalogTargetState,
)
from his_config_governance.registry.item_registry import ItemRegistry
from his_config_governance.supervisor.auditor import ConfigChangeAuditor
from his_config_governance.supervisor.retry import (
    EscalationOutcome,
    RetryPolicy,
    apply_escalation,
    backoff_delay,
    retry_with_backoff,
)


# ---------------------------------------------------------------------------
# fixtures / hooks
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_state():
    """每个测试前后重置审计后端 + CLI runtime 单例。"""
    reset_default_backend()
    reset_runtime()
    yield
    reset_default_backend()
    reset_runtime()


def _make_pipeline() -> ConfigChangePipeline:
    """构造一个简单 pipeline;默认 confirm_callback 返回 True(自动 APPLIED)。"""
    pipeline = SequentialConfigChangePipeline(name="test-pipeline")
    return pipeline


def _make_item(
    qualified_name: str = "PRICE.OUTPATIENT.EXAMPLE_RETRY",
    state: ConfigState = ConfigState.DRAFT,
) -> ConfigItem:
    return ConfigItem(
        qualified_name=qualified_name,
        kind=HisConfigItemKind.PRICE,
        state=state,
        payload={"item_code": "EXAMPLE_RETRY", "unit_price": 1.0},
    )


def _make_auditor(
    *, pipeline_factory=None
) -> tuple[ConfigChangeAuditor, ItemRegistry]:
    registry = ItemRegistry()
    pipeline = pipeline_factory() if pipeline_factory else _make_pipeline()
    auditor = ConfigChangeAuditor(registry=registry, pipeline=pipeline)
    return auditor, registry


# ===========================================================================
# 1) RetryPolicy 校验
# ===========================================================================


class TestRetryPolicy:
    def test_default_values(self):
        policy = RetryPolicy()
        assert policy.max_attempts == 3
        assert policy.base_delay_seconds == 1.0
        assert policy.max_delay_seconds == 30.0
        assert policy.jitter is True

    def test_max_attempts_must_be_positive(self):
        with pytest.raises(ValueError, match="max_attempts"):
            RetryPolicy(max_attempts=0)

    def test_base_delay_must_be_positive(self):
        with pytest.raises(ValueError, match="base_delay_seconds"):
            RetryPolicy(base_delay_seconds=0)

    def test_max_delay_must_be_greater_or_equal_base(self):
        with pytest.raises(ValueError, match="max_delay_seconds"):
            RetryPolicy(base_delay_seconds=5.0, max_delay_seconds=2.0)


# ===========================================================================
# 2) backoff_delay 公式
# ===========================================================================


class TestBackoffDelay:
    def test_attempt_zero(self):
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=60.0,
            jitter=False,
        )
        # attempt 0: base * 2^0 = 1.0
        assert backoff_delay(0, policy) == 1.0

    def test_attempt_one(self):
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=60.0,
            jitter=False,
        )
        # attempt 1: base * 2^1 = 2.0
        assert backoff_delay(1, policy) == 2.0

    def test_attempt_two(self):
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=60.0,
            jitter=False,
        )
        # attempt 2: base * 2^2 = 4.0
        assert backoff_delay(2, policy) == 4.0

    def test_attempt_three(self):
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=60.0,
            jitter=False,
        )
        # attempt 3: base * 2^3 = 8.0
        assert backoff_delay(3, policy) == 8.0

    def test_max_delay_cap(self):
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=5.0,
            jitter=False,
        )
        # attempt 5: base * 2^5 = 32, capped at 5.0
        assert backoff_delay(5, policy) == 5.0

    def test_negative_attempt_clamps_to_zero(self):
        policy = RetryPolicy(
            base_delay_seconds=2.0,
            max_delay_seconds=60.0,
            jitter=False,
        )
        # attempt -1 -> clamped to 0 -> base * 2^0 = 2.0
        assert backoff_delay(-1, policy) == 2.0

    def test_jitter_range(self):
        """jitter=True 时延迟在 [base * 2^attempt, base * 2^attempt + base) 之间。"""
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=60.0,
            jitter=True,
        )
        # 跑 100 次,所有结果应 >= base * 2^attempt 且 < base * 2^attempt + base
        # attempt 2: base * 2^2 = 4.0; jitter 在 [0, base) = [0, 1.0)
        for _ in range(100):
            delay = backoff_delay(2, policy)
            assert 4.0 <= delay < 5.0, f"unexpected delay: {delay}"

    def test_jitter_disabled(self):
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=60.0,
            jitter=False,
        )
        for _ in range(50):
            assert backoff_delay(3, policy) == 8.0

    def test_deterministic_rng(self):
        """注入 rng 应给出确定性的 jitter。"""
        policy = RetryPolicy(
            base_delay_seconds=1.0,
            max_delay_seconds=60.0,
            jitter=True,
        )
        rng_a = random.Random(42)
        rng_b = random.Random(42)
        # 同一种子跑出同样的 jitter
        for attempt in range(5):
            assert backoff_delay(attempt, policy, rng=rng_a) == backoff_delay(
                attempt, policy, rng=rng_b
            )

    def test_jitter_does_not_push_past_max_plus_base(self):
        """jitter 叠加后仍受 max_delay + base 封顶约束。"""
        policy = RetryPolicy(
            base_delay_seconds=10.0,
            max_delay_seconds=10.0,  # 等于 base,极端边界
            jitter=True,
        )
        # 即便 jitter 拉到最大,delay <= max_delay + base = 20.0
        for _ in range(100):
            delay = backoff_delay(5, policy)
            assert delay <= 20.0


# ===========================================================================
# 3) retry_with_backoff
# ===========================================================================


class TestRetryWithBackoff:
    def test_success_first_try(self):
        calls = []

        def func():
            calls.append(1)
            return "ok"

        result = retry_with_backoff(func)
        assert result == "ok"
        assert len(calls) == 1

    def test_success_after_two_tries(self):
        calls = []

        def func():
            calls.append(1)
            if len(calls) < 2:
                raise ValueError("transient")
            return "recovered"

        sleeps = []
        result = retry_with_backoff(
            func, policy=RetryPolicy(max_attempts=3, jitter=False),
            sleep=lambda d: sleeps.append(d),
        )
        assert result == "recovered"
        assert len(calls) == 2
        # 第 1 次失败后 sleep 一次
        assert len(sleeps) == 1
        assert sleeps[0] == 1.0  # attempt 0: base * 2^0 = 1.0

    def test_exhaustion_raises_backoff_tripped(self):
        calls = []

        def func():
            calls.append(1)
            raise ValueError(f"fail-{len(calls)}")

        with pytest.raises(ConfigChangeException) as exc_info:
            retry_with_backoff(
                func, policy=RetryPolicy(max_attempts=3, jitter=False),
                sleep=lambda d: None,
            )
        assert exc_info.value.error_code == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED
        # FFDC 五字段齐
        ffdc = exc_info.value.to_ffdc_dict()
        assert "reportedClassName" in ffdc
        assert "reportedActionDescription" in ffdc
        assert "reportedCausedBy" in ffdc
        assert "relatedProperties" in ffdc
        assert "caught" in ffdc
        # properties 含 max_attempts + last_caught
        assert exc_info.value.properties["max_attempts"] == 3
        assert "fail-3" in exc_info.value.properties["last_caught"]

    def test_exhaustion_sleep_count_matches_attempts_minus_one(self):
        calls = []
        sleeps = []

        def func():
            calls.append(1)
            raise ValueError("always fail")

        with pytest.raises(ConfigChangeException):
            retry_with_backoff(
                func, policy=RetryPolicy(max_attempts=4, jitter=False),
                sleep=lambda d: sleeps.append(d),
            )
        assert len(calls) == 4
        # 3 次失败后 sleep 各一次,共 3 次
        assert len(sleeps) == 3

    def test_on_failure_callback(self):
        failures = []

        def func():
            raise ValueError("boom")

        def on_failure(attempt, exc):
            failures.append((attempt, type(exc).__name__))

        with pytest.raises(ConfigChangeException):
            retry_with_backoff(
                func, policy=RetryPolicy(max_attempts=3, jitter=False),
                on_failure=on_failure, sleep=lambda d: None,
            )
        assert len(failures) == 3
        assert all(name == "ValueError" for _, name in failures)
        assert [a for a, _ in failures] == [0, 1, 2]

    def test_on_failure_exception_does_not_propagate(self):
        """on_failure 抛错不污染重试主路径。"""

        def func():
            raise ValueError("boom")

        def on_failure(attempt, exc):
            raise RuntimeError("audit failure")

        with pytest.raises(ConfigChangeException):
            retry_with_backoff(
                func, policy=RetryPolicy(max_attempts=2, jitter=False),
                on_failure=on_failure, sleep=lambda d: None,
            )

    def test_caught_field_preserved(self):
        def func():
            raise KeyError("special-key")

        with pytest.raises(ConfigChangeException) as exc_info:
            retry_with_backoff(
                func, policy=RetryPolicy(max_attempts=2, jitter=False),
                sleep=lambda d: None,
            )
        # caught 字段含原始异常摘要
        assert "KeyError" in exc_info.value.properties["last_caught"]
        assert exc_info.value.caused_by is not None
        assert isinstance(exc_info.value.caused_by, KeyError)


# ===========================================================================
# 4) apply_escalation —— 升级态核心入口
# ===========================================================================


class TestApplyEscalation:
    def test_draft_to_awaiting_human_retry(self):
        item = _make_item(state=ConfigState.DRAFT)
        exc = ConfigChangeException(
            action="network down",
            code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
        )
        outcome = apply_escalation(item, exc)
        assert outcome.previous_state == ConfigState.DRAFT
        assert outcome.item.state == ConfigState.AWAITING_HUMAN_RETRY
        assert outcome.error_code == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED
        assert "network down" in outcome.reason

    def test_intermediate_state_to_awaiting_human_retry(self):
        for source in (
            ConfigState.COMPLIANCE_OK,
            ConfigState.IMPACT_OK,
            ConfigState.DRYRUN_OK,
            ConfigState.AWAITING_CONFIRM,
        ):
            item = _make_item(state=source)
            outcome = apply_escalation(
                item,
                ConfigChangeException(
                    action="x",
                    code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
                ),
            )
            assert outcome.previous_state == source
            assert outcome.item.state == ConfigState.AWAITING_HUMAN_RETRY

    def test_idempotent_on_already_awaiting_human_retry(self):
        """已是 AWAITING_HUMAN_RETRY 时,apply_escalation 幂等返回。"""
        item = _make_item(state=ConfigState.AWAITING_HUMAN_RETRY)
        outcome = apply_escalation(
            item,
            ConfigChangeException(
                action="x", code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED
            ),
        )
        assert outcome.previous_state == ConfigState.AWAITING_HUMAN_RETRY
        assert outcome.item.state == ConfigState.AWAITING_HUMAN_RETRY
        assert outcome.reason == "already_in_awaiting_human_retry"

    def test_revoked_state_cannot_be_escalated(self):
        item = _make_item(state=ConfigState.REVOKED)
        with pytest.raises(ConfigChangeException) as exc_info:
            apply_escalation(
                item,
                ConfigChangeException(
                    action="x",
                    code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
                ),
            )
        # 非法跃迁抛 INVALID_TRANSITION
        assert exc_info.value.error_code == ErrorCode.INVALID_TRANSITION

    def test_outcome_to_dict(self):
        item = _make_item(state=ConfigState.DRAFT)
        outcome = apply_escalation(
            item,
            ConfigChangeException(
                action="x",
                code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
            ),
        )
        d = outcome.to_dict()
        assert d["qualified_name"] == item.qualified_name
        assert d["previous_state"] == "DRAFT"
        assert d["new_state"] == "AWAITING_HUMAN_RETRY"
        assert d["error_code"] == "HIS-CC-7002"
        assert "upgraded_at" in d

    def test_uses_now_for_deterministic_upgraded_at(self):
        item = _make_item(state=ConfigState.DRAFT)
        fixed = datetime(2026, 8, 14, 18, 13, 54, tzinfo=timezone.utc)
        outcome = apply_escalation(
            item,
            ConfigChangeException(
                action="x",
                code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
            ),
            now=fixed,
        )
        assert outcome.upgraded_at == fixed.isoformat()

    def test_non_configchange_exception_extracts_error_code(self):
        """非 ConfigChangeException 时,error_code 默认 SUPERVISOR_BACKOFF_TRIPPED。"""
        item = _make_item(state=ConfigState.DRAFT)
        outcome = apply_escalation(item, ValueError("plain error"))
        assert outcome.error_code == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED
        assert "ValueError" in outcome.reason

    def test_with_non_draft_terminal_state(self):
        """APPLIED 仍可推到 AWAITING_HUMAN_RETRY(应对网络故障后重试耗尽)。"""
        item = _make_item(state=ConfigState.APPLIED)
        outcome = apply_escalation(
            item,
            ConfigChangeException(
                action="x",
                code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
            ),
        )
        assert outcome.previous_state == ConfigState.APPLIED
        assert outcome.item.state == ConfigState.AWAITING_HUMAN_RETRY


# ===========================================================================
# 5) ConfigChangeAuditor.apply_human_escalation
# ===========================================================================


class TestAuditorApplyHumanEscalation:
    def test_happy_path(self):
        auditor, registry = _make_auditor()
        backend = InMemoryAuditLogBackend()
        set_default_backend(backend)
        item = _make_item(state=ConfigState.DRAFT)
        registry.register(item)

        exc = ConfigChangeException(
            action="network down",
            code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
        )
        outcome = auditor.apply_human_escalation(item.qualified_name, exc)
        assert outcome.previous_state == ConfigState.DRAFT
        assert outcome.item.state == ConfigState.AWAITING_HUMAN_RETRY
        # 注册表回写
        assert registry.lookup(item.qualified_name).state == ConfigState.AWAITING_HUMAN_RETRY
        # CatalogTarget 标 FAILED
        tgt = auditor.get_target(item.qualified_name)
        assert tgt is not None
        assert tgt.state == CatalogTargetState.FAILED
        # 审计写入
        chain = backend.list()
        assert any(e.messageId == "HIS-CC-7002" for e in chain)
        # properties 含 previous_state / new_state / reason
        audit_with_props = next(
            e for e in chain if e.messageId == "HIS-CC-7002"
        )
        assert audit_with_props.properties["previous_state"] == "DRAFT"
        assert audit_with_props.properties["new_state"] == "AWAITING_HUMAN_RETRY"

    def test_missing_item_raises(self):
        auditor, _ = _make_auditor()
        with pytest.raises(ConfigChangeException) as exc_info:
            auditor.apply_human_escalation(
                "NEVER.REGISTERED",
                ConfigChangeException(
                    action="x",
                    code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
                ),
            )
        assert exc_info.value.error_code == ErrorCode.MISSING_QUALIFIED_NAME

    def test_idempotent_on_awaiting_human_retry(self):
        auditor, registry = _make_auditor()
        backend = InMemoryAuditLogBackend()
        set_default_backend(backend)
        item = _make_item(state=ConfigState.AWAITING_HUMAN_RETRY)
        registry.register(item)
        auditor.apply_human_escalation(
            item.qualified_name,
            ConfigChangeException(
                action="x",
                code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
            ),
        )
        # 状态保持 AWAITING_HUMAN_RETRY
        assert (
            registry.lookup(item.qualified_name).state
            == ConfigState.AWAITING_HUMAN_RETRY
        )


# ===========================================================================
# 6) ConfigChangeAuditor.human_retry
# ===========================================================================


class TestAuditorHumanRetry:
    def test_retry_pushes_back_to_draft_and_reruns(self):
        auditor, registry = _make_auditor()
        backend = InMemoryAuditLogBackend()
        set_default_backend(backend)
        item = _make_item(state=ConfigState.AWAITING_HUMAN_RETRY)
        registry.register(item)
        # 触发一次扫描,把 CatalogTarget 标 FAILED 准备 reset
        auditor.scan_targets()

        # 让 pipeline 在 retry 后能跑完(SequentialConfigChangePipeline 默认 confirm_callback=None -> 停 AWAITING_CONFIRM)
        result = auditor.human_retry(item.qualified_name)
        assert result is not None
        # 重新跑完管线,状态应在 AWAITING_CONFIRM(因为默认 confirm_callback=None)
        assert result.item.state in (
            ConfigState.AWAITING_CONFIRM,
            ConfigState.APPLIED,
            ConfigState.DRAFT,
        )
        # 注册表已更新
        assert registry.lookup(item.qualified_name).state == result.item.state

    def test_retry_returns_none_when_not_in_awaiting_human_retry(self):
        auditor, registry = _make_auditor()
        item = _make_item(state=ConfigState.DRAFT)
        registry.register(item)
        result = auditor.human_retry(item.qualified_name)
        assert result is None

    def test_retry_returns_none_when_not_registered(self):
        auditor, _ = _make_auditor()
        result = auditor.human_retry("NEVER.REGISTERED")
        assert result is None

    def test_retry_resets_catalog_target_retry_count(self):
        auditor, registry = _make_auditor()
        item = _make_item(state=ConfigState.AWAITING_HUMAN_RETRY)
        registry.register(item)
        # 手动创建 CatalogTarget 并标 FAILED
        tgt = CatalogTarget(qualified_name=item.qualified_name)
        auditor._targets[item.qualified_name] = tgt
        tgt.mark_failed(note="test setup")
        tgt.retry_count = 3
        assert tgt.state == CatalogTargetState.FAILED

        auditor.human_retry(item.qualified_name)
        # retry_count 被重置
        tgt_after = auditor.get_target(item.qualified_name)
        # 重跑后 CatalogTarget 已 DONE(retest 后)
        assert tgt_after.state == CatalogTargetState.DONE
        assert tgt_after.retry_count == 0


# ===========================================================================
# 7) ConfigChangeAuditor.human_skip
# ===========================================================================


class TestAuditorHumanSkip:
    def test_skip_pushes_to_revoked(self):
        auditor, registry = _make_auditor()
        backend = InMemoryAuditLogBackend()
        set_default_backend(backend)
        item = _make_item(state=ConfigState.AWAITING_HUMAN_RETRY)
        registry.register(item)

        new_item = auditor.human_skip(item.qualified_name, user="info-tech")
        assert new_item is not None
        assert new_item.state == ConfigState.REVOKED
        assert registry.lookup(item.qualified_name).state == ConfigState.REVOKED
        # 审计写入,user 在 properties
        chain = backend.list()
        audit = next(e for e in chain if e.messageId == "HIS-CC-7002")
        assert audit.properties["user"] == "info-tech"
        assert audit.properties["action"] == "human_skip"

    def test_skip_returns_none_when_not_in_awaiting_human_retry(self):
        auditor, registry = _make_auditor()
        item = _make_item(state=ConfigState.DRAFT)
        registry.register(item)
        new_item = auditor.human_skip(item.qualified_name, user="info-tech")
        assert new_item is None

    def test_skip_returns_none_when_not_registered(self):
        auditor, _ = _make_auditor()
        new_item = auditor.human_skip("NEVER.REGISTERED", user="info-tech")
        assert new_item is None


# ===========================================================================
# 8) CLI retry / skip 子命令 e2e
# ===========================================================================


class TestCLIRetrySkip:
    def test_retry_command_e2e(self):
        runner = CliRunner()
        # 1) 触发一次到 AWAITING_HUMAN_RETRY —— 需要先让 trigger 失败 N 次
        # 直接用 runtime.auditor 推
        runtime = build_default_runtime()
        item = _make_item(state=ConfigState.AWAITING_HUMAN_RETRY)
        runtime.registry.register(item)
        runtime.auditor.scan_targets()

        # 2) his-cg retry <qn>
        result = runner.invoke(
            cli,
            ["retry", "-qn", item.qualified_name],
            catch_exceptions=False,
        )
        # 退出码 0(成功)
        assert result.exit_code == 0, result.output
        assert "final_state" in result.output or "state_timeline" in result.output

    def test_retry_command_rejects_wrong_state(self):
        runner = CliRunner()
        runtime = build_default_runtime()
        item = _make_item(state=ConfigState.DRAFT)
        runtime.registry.register(item)
        result = runner.invoke(cli, ["retry", "-qn", item.qualified_name])
        assert result.exit_code == 1
        assert "expected AWAITING_HUMAN_RETRY" in result.output

    def test_retry_command_rejects_unknown_qn(self):
        runner = CliRunner()
        result = runner.invoke(cli, ["retry", "-qn", "NEVER.REGISTERED"])
        assert result.exit_code == 2
        assert "not registered" in result.output

    def test_skip_command_e2e(self):
        runner = CliRunner()
        runtime = build_default_runtime()
        item = _make_item(state=ConfigState.AWAITING_HUMAN_RETRY)
        runtime.registry.register(item)

        result = runner.invoke(
            cli,
            [
                "skip",
                "-qn",
                item.qualified_name,
                "-u",
                "info-tech",
                "-r",
                "配置作废",
            ],
            catch_exceptions=False,
        )
        assert result.exit_code == 0, result.output
        assert "REVOKED" in result.output
        # 状态推到 REVOKED
        assert runtime.registry.lookup(item.qualified_name).state == ConfigState.REVOKED

    def test_skip_command_rejects_wrong_state(self):
        runner = CliRunner()
        runtime = build_default_runtime()
        item = _make_item(state=ConfigState.DRAFT)
        runtime.registry.register(item)
        result = runner.invoke(
            cli, ["skip", "-qn", item.qualified_name, "-u", "info-tech"]
        )
        assert result.exit_code == 1
        assert "expected AWAITING_HUMAN_RETRY" in result.output

    def test_skip_command_rejects_unknown_qn(self):
        runner = CliRunner()
        result = runner.invoke(
            cli, ["skip", "-qn", "NEVER.REGISTERED", "-u", "info-tech"]
        )
        assert result.exit_code == 2
        assert "not registered" in result.output


# ===========================================================================
# 9) 状态机邻接表扩展 —— AWAITING_HUMAN_RETRY
# ===========================================================================


class TestStateMachineAwaitingHumanRetry:
    def test_awaiting_human_retry_in_transitions(self):
        """DRAFT / COMPLIANCE_OK / IMPACT_OK / DRYRUN_OK / AWAITING_CONFIRM 都能到 AWAITING_HUMAN_RETRY。"""
        for source in (
            ConfigState.DRAFT,
            ConfigState.COMPLIANCE_OK,
            ConfigState.IMPACT_OK,
            ConfigState.DRYRUN_OK,
            ConfigState.AWAITING_CONFIRM,
        ):
            assert ConfigState.AWAITING_HUMAN_RETRY in ALLOWED_TRANSITIONS[source]

    def test_awaiting_human_retry_to_draft(self):
        """AWAITING_HUMAN_RETRY 可推回 DRAFT(retry)。"""
        assert ConfigState.DRAFT in ALLOWED_TRANSITIONS[ConfigState.AWAITING_HUMAN_RETRY]

    def test_awaiting_human_retry_to_revoked(self):
        """AWAITING_HUMAN_RETRY 可推 REVOKED(skip)。"""
        assert ConfigState.REVOKED in ALLOWED_TRANSITIONS[ConfigState.AWAITING_HUMAN_RETRY]

    def test_awaiting_human_retry_cannot_jump_to_applied(self):
        """AWAITING_HUMAN_RETRY 不能直接跳 APPLIED。"""
        with pytest.raises(ConfigChangeException):
            advance(ConfigState.AWAITING_HUMAN_RETRY, ConfigState.APPLIED)

    def test_awaiting_human_retry_advance_to_draft_succeeds(self):
        new = advance(ConfigState.AWAITING_HUMAN_RETRY, ConfigState.DRAFT)
        assert new == ConfigState.DRAFT

    def test_awaiting_human_retry_advance_to_revoked_succeeds(self):
        new = advance(ConfigState.AWAITING_HUMAN_RETRY, ConfigState.REVOKED)
        assert new == ConfigState.REVOKED

    def test_revoked_cannot_go_to_awaiting_human_retry(self):
        """REVOKED 是终态,不能再升级。"""
        assert ConfigState.AWAITING_HUMAN_RETRY not in ALLOWED_TRANSITIONS[ConfigState.REVOKED]


# ===========================================================================
# 10) 端到端集成:retry → DRAFT → 管线重跑
# ===========================================================================


class TestEndToEndRetryFlow:
    def test_full_escalation_retry_skip_cycle(self):
        """完整周期:管线失败 → 升级 → retry → 推回 → skip → REVOKED。"""
        # Phase A: 升级
        auditor, registry = _make_auditor()
        backend = InMemoryAuditLogBackend()
        set_default_backend(backend)

        item = _make_item(state=ConfigState.DRAFT)
        registry.register(item)

        # 模拟重试耗尽
        auditor.apply_human_escalation(
            item.qualified_name,
            ConfigChangeException(
                action="network exhausted",
                code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
            ),
        )
        assert registry.lookup(item.qualified_name).state == ConfigState.AWAITING_HUMAN_RETRY

        # Phase B: 推回 DRAFT 重跑
        result = auditor.human_retry(item.qualified_name)
        assert result is not None
        # 重跑后状态由管线推进(取决于 confirm_callback,此处默认 AWAITING_CONFIRM)
        after_retry = registry.lookup(item.qualified_name).state
        assert after_retry != ConfigState.AWAITING_HUMAN_RETRY

        # Phase C: 模拟再次失败 -> 升级
        auditor.apply_human_escalation(
            item.qualified_name,
            ConfigChangeException(
                action="network exhausted again",
                code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
            ),
        )
        assert registry.lookup(item.qualified_name).state == ConfigState.AWAITING_HUMAN_RETRY

        # Phase D: skip
        new_item = auditor.human_skip(item.qualified_name, user="price-admin")
        assert new_item.state == ConfigState.REVOKED
        assert registry.lookup(item.qualified_name).state == ConfigState.REVOKED

        # 审计链至少含 2 条 HIS-CC-7002
        backoff_audits = [
            e for e in backend.list() if e.messageId == "HIS-CC-7002"
        ]
        assert len(backoff_audits) >= 2


# ===========================================================================
# 11) 线程安全
# ===========================================================================


class TestThreadSafety:
    def test_concurrent_apply_escalation(self):
        """多线程并发调 apply_escalation 不应崩或数据错乱。"""
        auditor, registry = _make_auditor()
        item = _make_item(state=ConfigState.DRAFT)
        registry.register(item)
        results = []
        errors = []

        def worker():
            try:
                outcome = auditor.apply_human_escalation(
                    item.qualified_name,
                    ConfigChangeException(
                        action="concurrent",
                        code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
                    ),
                )
                results.append(outcome)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert errors == []
        # 所有线程都拿到 EscalationOutcome
        assert len(results) == 5
        # 最终状态是 AWAITING_HUMAN_RETRY
        assert (
            registry.lookup(item.qualified_name).state
            == ConfigState.AWAITING_HUMAN_RETRY
        )


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
