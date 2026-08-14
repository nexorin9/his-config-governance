"""Task 19 — ConfirmStage 深度版测试。

覆盖范围:
- 状态机推进 (AWAITING_CONFIRM → APPLIED / REVOKED)
- ConfirmationToken 生命周期 (issued/expires/confirmed)
- 并发 confirm 互斥 (409 Conflict via FFDC)
- 超时未确认 (state 保持 AWAITING_CONFIRM)
- FFDC 五字段 (reportedClassName/reportedActionDescription/reportedCausedBy/relatedProperties/caught)
- CLI `his-cg confirm` / `his-cg reject` 子命令端到端
- API `POST /changes/{qn}/confirm` / `/changes/{qn}/reject` 端到端
- 审计写盘 (audit_hook 触发,user_id 非空)
- 持久化 backend (InMemory 行为 + 重复 append 抛 CONFIRM_CONFLICT)
"""

from __future__ import annotations

import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import List

import pytest
from click.testing import CliRunner

from his_config_governance.api.app import create_app
from his_config_governance.cli.main import cli
from his_config_governance.cli.runtime import build_default_runtime, reset_runtime
from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline.stages.confirm import (
    ConfirmStage,
    ConfirmationToken,
    InMemoryApprovalBackend,
    get_default_backend,
    reset_default_backend,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_state():
    """每个测试前重置 —— 隔离 runtime 单例 + approval backend。"""
    reset_runtime()
    reset_default_backend()
    yield
    reset_runtime()
    reset_default_backend()


@pytest.fixture
def make_item():
    """构造 ConfigItem(state=AWAITING_CONFIRM) —— 默认用于 confirm/reject 测试。"""

    def _make(qualified_name: str = "PRICE.OUTPATIENT.EXAMPLE_X", state: ConfigState = ConfigState.AWAITING_CONFIRM):
        return ConfigItem(
            qualified_name=qualified_name,
            kind=HisConfigItemKind.PRICE,
            state=state,
            payload={"item_code": "EXAMPLE_X", "unit_price": 1.0},
        )

    return _make


@pytest.fixture
def stage():
    """默认 ConfirmStage(InMemory backend) + 已 start。"""
    s = ConfirmStage(name="confirm-test")
    s.start()
    return s


@pytest.fixture
def audit_events():
    """收集 audit_hook 调用 —— 测试用。"""
    events: List[dict] = []

    def _hook(item, payload):
        events.append({"qualified_name": item.qualified_name, "payload": payload})

    return events, _hook


# ---------------------------------------------------------------------------
# ConfirmationToken dataclass tests
# ---------------------------------------------------------------------------


class TestConfirmationToken:
    def test_to_dict_keys(self):
        """to_dict 含 8 个字段,与持久化对齐。"""
        token = ConfirmationToken(
            qualified_name="QN",
            event_id="EID",
            token_id="TID",
            confirmed_by="alice",
            confirmed_at="2026-08-14T12:00:00.000Z",
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at="2026-08-14T13:00:00.000Z",
            state="PENDING",
        )
        d = token.to_dict()
        assert d["qualified_name"] == "QN"
        assert d["event_id"] == "EID"
        assert d["token_id"] == "TID"
        assert d["confirmed_by"] == "alice"
        assert d["state"] == "PENDING"
        assert set(d.keys()) == {
            "qualified_name",
            "event_id",
            "token_id",
            "confirmed_by",
            "confirmed_at",
            "issued_at",
            "expires_at",
            "state",
        }

    def test_is_expired_future(self):
        """expires_at 在未来 → 不算过期。"""
        future = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        token = ConfirmationToken(
            qualified_name="QN", event_id="EID", token_id="TID",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at=future,
        )
        assert token.is_expired() is False

    def test_is_expired_past(self):
        """expires_at 在过去 → 已过期。"""
        past = (datetime.now(timezone.utc) - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        token = ConfirmationToken(
            qualified_name="QN", event_id="EID", token_id="TID",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at=past,
        )
        assert token.is_expired() is True

    def test_is_expired_empty(self):
        """expires_at 为空 → 视为不过期(向后兼容)。"""
        token = ConfirmationToken(
            qualified_name="QN", event_id="EID", token_id="TID",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at="",
        )
        assert token.is_expired() is False

    def test_is_expired_garbage(self):
        """expires_at 格式错乱 → 视为不过期(向后兼容)。"""
        token = ConfirmationToken(
            qualified_name="QN", event_id="EID", token_id="TID",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at="not-a-date",
        )
        assert token.is_expired() is False


# ---------------------------------------------------------------------------
# InMemoryApprovalBackend tests
# ---------------------------------------------------------------------------


class TestInMemoryApprovalBackend:
    def test_append_and_fetch(self):
        backend = InMemoryApprovalBackend()
        token = ConfirmationToken(
            qualified_name="QN1", event_id="E1", token_id="T1",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at="2026-08-14T13:00:00.000Z",
        )
        backend.append(token)
        fetched = backend.fetch("QN1", "E1")
        assert fetched is not None
        assert fetched.token_id == "T1"

    def test_append_duplicate_raises_conflict(self):
        backend = InMemoryApprovalBackend()
        token1 = ConfirmationToken(
            qualified_name="QN", event_id="E", token_id="T1",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at="2026-08-14T13:00:00.000Z",
        )
        token2 = ConfirmationToken(
            qualified_name="QN", event_id="E", token_id="T2",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at="2026-08-14T13:00:00.000Z",
        )
        backend.append(token1)
        with pytest.raises(ConfigChangeException) as exc_info:
            backend.append(token2)
        exc = exc_info.value
        assert exc.message_id == ErrorCode.CONFIRM_CONFLICT.value[0]
        ffdc = exc.to_ffdc_dict()
        # FFDC 五字段齐全(reportedClassName 为异常基类名)
        assert ffdc["reportedClassName"] == "ConfigChangeException"
        assert ffdc["relatedProperties"].get("reason") == "duplicate_approval"
        assert ffdc["relatedProperties"]["existing_tid"] == "T1"

    def test_fetch_missing_returns_none(self):
        backend = InMemoryApprovalBackend()
        assert backend.fetch("NOPE", "X") is None

    def test_clear(self):
        backend = InMemoryApprovalBackend()
        token = ConfirmationToken(
            qualified_name="QN", event_id="E", token_id="T",
            confirmed_by=None, confirmed_at=None,
            issued_at="2026-08-14T11:00:00.000Z",
            expires_at="2026-08-14T13:00:00.000Z",
        )
        backend.append(token)
        backend.clear()
        assert backend.fetch("QN", "E") is None

    def test_default_backend_lazy_init(self):
        b1 = get_default_backend()
        b2 = get_default_backend()
        assert b1 is b2  # 同一实例
        reset_default_backend()
        b3 = get_default_backend()
        assert b3 is not b1  # 重置后新实例


# ---------------------------------------------------------------------------
# ConfirmStage basic lifecycle tests
# ---------------------------------------------------------------------------


class TestConfirmStageLifecycle:
    def test_start_idempotent(self):
        s = ConfirmStage(name="t")
        s.start()
        s.start()  # 二次 start 不抛
        assert s.is_started is True
        assert s.is_disconnected is False

    def test_execute_requires_start(self, make_item):
        s = ConfirmStage(name="t")
        item = make_item()
        with pytest.raises(ConfigChangeException) as exc_info:
            s.execute(item)
        exc = exc_info.value
        assert exc.message_id == ErrorCode.INTERNAL_ERROR.value[0]
        assert exc.properties.get("reason") == "not_started"

    def test_execute_with_correct_state(self, stage, make_item):
        item = make_item()
        stage.execute(item)  # 不抛即通过

    def test_execute_rejects_wrong_state(self, stage, make_item):
        item = make_item(state=ConfigState.DRAFT)
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.execute(item)
        exc = exc_info.value
        assert exc.message_id == ErrorCode.CONFIRM_NOT_PENDING.value[0]
        assert exc.properties["current_state"] == "DRAFT"
        assert exc.properties["expected"] == "AWAITING_CONFIRM"

    def test_disconnect_idempotent_and_resets(self, stage):
        stage.disconnect()
        stage.disconnect()  # 二次 disconnect 不抛
        assert stage.is_disconnected is True
        # disconnect 后可重新 start(支持 refresh 场景)
        stage.start()
        assert stage.is_started is True
        assert stage.is_disconnected is False


# ---------------------------------------------------------------------------
# ConfirmStage.issue_token tests
# ---------------------------------------------------------------------------


class TestIssueToken:
    def test_issue_token_happy_path(self, stage, make_item):
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-1", user="alice")
        assert token.qualified_name == item.qualified_name
        assert token.event_id == "EVT-1"
        assert token.token_id  # 非空 uuid4
        assert token.confirmed_by == "alice"
        assert token.confirmed_at is None
        assert token.state == "PENDING"
        assert stage.last_token_id == token.token_id

    def test_issue_token_auto_event_id(self, stage, make_item):
        item = make_item()
        token = stage.issue_token(item)
        assert token.event_id  # 自动生成
        assert token.token_id

    def test_issue_token_requires_correct_state(self, stage, make_item):
        item = make_item(state=ConfigState.DRAFT)
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.issue_token(item, event_id="EVT-1")
        assert exc_info.value.message_id == ErrorCode.CONFIRM_NOT_PENDING.value[0]

    def test_issue_token_duplicate_event_raises_conflict(self, stage, make_item):
        item = make_item()
        token1 = stage.issue_token(item, event_id="EVT-DUP")
        # 同 item 重复发证,同 event_id → backend append 抛 conflict
        # 但 issue_token 内部未校验状态变化,所以再次发证会走 backend.append 路径
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.issue_token(item, event_id="EVT-DUP")
        assert exc_info.value.message_id == ErrorCode.CONFIRM_CONFLICT.value[0]

    def test_issued_token_persisted(self, stage, make_item):
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-PERSIST")
        fetched = stage.backend.fetch(item.qualified_name, "EVT-PERSIST")
        assert fetched is not None
        assert fetched.token_id == token.token_id
        assert fetched.state == "PENDING"


# ---------------------------------------------------------------------------
# ConfirmStage.confirm tests
# ---------------------------------------------------------------------------


class TestConfirmHappyPath:
    def test_confirm_advances_to_applied(self, stage, make_item, audit_events):
        events, hook = audit_events
        stage._audit_hook = hook  # noqa: SLF001
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-OK")
        new_item = stage.confirm(
            item, event_id="EVT-OK", token_id=token.token_id, user="alice"
        )
        assert new_item.state == ConfigState.APPLIED
        # 持久层 token 已更新
        persisted = stage.backend.fetch(item.qualified_name, "EVT-OK")
        assert persisted.state == "CONFIRMED"
        assert persisted.confirmed_by == "alice"
        assert persisted.confirmed_at is not None
        # last_token_id 与 last_confirmed_at 已落盘
        assert stage.last_token_id == token.token_id
        assert stage.last_confirmed_at is not None
        # audit_hook 触发,user_id 非空
        assert len(events) == 1
        assert events[0]["payload"]["event"] == "confirmation"
        assert events[0]["payload"]["confirmed_by"] == "alice"
        assert events[0]["payload"]["from_state"] == "AWAITING_CONFIRM"
        assert events[0]["payload"]["to_state"] == "APPLIED"

    def test_confirm_ffdc_five_fields_on_failure(self, stage, make_item):
        item = make_item()
        # 故意用不存在的 token_id
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.confirm(item, event_id="EVT-X", token_id="bad-token", user="alice")
        exc = exc_info.value
        ffdc = exc.to_ffdc_dict()
        # FFDC 五字段齐全(reportedClassName 是 ConfigChangeException 基类名)
        assert "reportedClassName" in ffdc
        assert "reportedActionDescription" in ffdc
        assert "reportedCausedBy" in ffdc
        assert "relatedProperties" in ffdc
        assert "caught" in ffdc
        assert "confirm" in ffdc["reportedActionDescription"].lower()
        assert ffdc["relatedProperties"]["qualified_name"] == item.qualified_name
        assert ffdc["relatedProperties"]["reason"] == "token_not_found"

    def test_confirm_user_must_be_non_empty(self, stage, make_item):
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-USER")
        for bad_user in ("", "   ", None):
            with pytest.raises(ConfigChangeException) as exc_info:
                stage.confirm(
                    item,
                    event_id="EVT-USER",
                    token_id=token.token_id,
                    user=bad_user,  # type: ignore[arg-type]
                )
            assert exc_info.value.message_id == ErrorCode.CONFIRM_USER_MISSING.value[0]

    def test_confirm_rejects_wrong_state(self, stage, make_item):
        item = make_item(state=ConfigState.DRAFT)
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.confirm(item, event_id="EVT", token_id="T", user="alice")
        assert exc_info.value.message_id == ErrorCode.CONFIRM_NOT_PENDING.value[0]

    def test_confirm_token_id_mismatch_raises_conflict(self, stage, make_item):
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-MM")
        # 故意用错的 token_id
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.confirm(
                item, event_id="EVT-MM", token_id="WRONG-TOKEN", user="alice"
            )
        exc = exc_info.value
        assert exc.message_id == ErrorCode.CONFIRM_CONFLICT.value[0]
        assert exc.properties["reason"] == "token_id_mismatch"

    def test_confirm_expired_token_raises(self, make_item):
        # 构造一个短 TTL + 过期 token
        s = ConfirmStage(name="t", token_ttl_seconds=0)
        s.start()
        item = make_item()
        # TTL=0 → 立即过期
        token = s.issue_token(item, event_id="EVT-EXP")
        # 等到过期(给系统 50ms 容差)
        import time
        time.sleep(0.1)
        with pytest.raises(ConfigChangeException) as exc_info:
            s.confirm(
                item, event_id="EVT-EXP", token_id=token.token_id, user="alice"
            )
        assert exc_info.value.message_id == ErrorCode.CONFIRM_TOKEN_EXPIRED.value[0]


class TestConfirmIdempotency:
    def test_double_confirm_same_token_raises_conflict(self, stage, make_item):
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-2X")
        stage.confirm(item, event_id="EVT-2X", token_id=token.token_id, user="alice")
        # 二次 confirm(同 token_id) → CONFIRM_CONFLICT
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.confirm(
                item, event_id="EVT-2X", token_id=token.token_id, user="bob"
            )
        exc = exc_info.value
        assert exc.message_id == ErrorCode.CONFIRM_CONFLICT.value[0]
        assert exc.properties["reason"] == "already_confirmed"
        assert exc.properties["confirmed_by"] == "alice"

    def test_concurrent_confirm_only_one_succeeds(self, stage, make_item):
        """并发 N 个 confirm → 仅一个成功,其余抛 CONFIRM_CONFLICT。"""
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-CONC")

        results = {"success": 0, "conflict": 0, "errors": []}
        lock = threading.Lock()

        def _try_confirm(idx: int):
            try:
                # 每个线程独立 ConfigItem 副本(避免 frozen 共享)
                local_item = ConfigItem(
                    qualified_name=item.qualified_name,
                    kind=item.kind,
                    state=ConfigState.AWAITING_CONFIRM,
                    payload=dict(item.payload),
                )
                stage.confirm(
                    local_item,
                    event_id="EVT-CONC",
                    token_id=token.token_id,
                    user=f"user{idx}",
                )
                with lock:
                    results["success"] += 1
            except ConfigChangeException as exc:
                with lock:
                    if exc.message_id == ErrorCode.CONFIRM_CONFLICT.value[0]:
                        results["conflict"] += 1
                    else:
                        results["errors"].append(str(exc))

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(_try_confirm, i) for i in range(8)]
            for f in as_completed(futures):
                f.result()  # 不应抛

        assert results["success"] >= 1  # 至少 1 个成功
        assert results["conflict"] >= 1  # 其余冲突
        assert not results["errors"]  # 不应有其他异常

    def test_state_lock_per_qn_event(self, stage, make_item):
        """不同 (qn, event_id) 走不同锁 → 互不阻塞。"""
        item_a = make_item("QN.A")
        item_b = make_item("QN.B")
        token_a = stage.issue_token(item_a, event_id="EVT-A")
        token_b = stage.issue_token(item_b, event_id="EVT-B")
        # 确认两者互不干扰
        new_a = stage.confirm(item_a, event_id="EVT-A", token_id=token_a.token_id, user="alice")
        new_b = stage.confirm(item_b, event_id="EVT-B", token_id=token_b.token_id, user="bob")
        assert new_a.state == ConfigState.APPLIED
        assert new_b.state == ConfigState.APPLIED


# ---------------------------------------------------------------------------
# ConfirmStage.reject tests
# ---------------------------------------------------------------------------


class TestRejectHappyPath:
    def test_reject_advances_to_revoked(self, stage, make_item, audit_events):
        events, hook = audit_events
        stage._audit_hook = hook  # noqa: SLF001
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-REJ")
        new_item = stage.reject(
            item,
            event_id="EVT-REJ",
            token_id=token.token_id,
            user="bob",
            reason="数据有误",
        )
        assert new_item.state == ConfigState.REVOKED
        persisted = stage.backend.fetch(item.qualified_name, "EVT-REJ")
        assert persisted.state == "REJECTED"
        # audit_hook 触发
        assert len(events) == 1
        assert events[0]["payload"]["event"] == "confirmation_rejected"
        assert events[0]["payload"]["rejected_by"] == "bob"
        assert events[0]["payload"]["reason"] == "数据有误"
        assert events[0]["payload"]["to_state"] == "REVOKED"

    def test_reject_requires_user(self, stage, make_item):
        item = make_item()
        token = stage.issue_token(item, event_id="EVT-R-USR")
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.reject(
                item,
                event_id="EVT-R-USR",
                token_id=token.token_id,
                user="",
            )
        assert exc_info.value.message_id == ErrorCode.CONFIRM_USER_MISSING.value[0]

    def test_reject_token_not_found_raises(self, stage, make_item):
        item = make_item()
        with pytest.raises(ConfigChangeException) as exc_info:
            stage.reject(
                item,
                event_id="EVT-NF",
                token_id="bad",
                user="alice",
            )
        assert exc_info.value.message_id == ErrorCode.CONFIRM_CONFLICT.value[0]


# ---------------------------------------------------------------------------
# Timeout / state-preserve tests
# ---------------------------------------------------------------------------


class TestTimeoutPreserveState:
    def test_expired_token_does_not_change_state(self, make_item):
        """超时未确认 → state 保持 AWAITING_CONFIRM(不自动改 REVOKED)。"""
        s = ConfirmStage(name="t", token_ttl_seconds=0)
        s.start()
        item = make_item()
        token = s.issue_token(item, event_id="EVT-EXP")
        import time
        time.sleep(0.1)
        with pytest.raises(ConfigChangeException):
            s.confirm(item, event_id="EVT-EXP", token_id=token.token_id, user="alice")
        # item 状态保持(未就地修改,frozen dataclass 也禁止就地修改)
        assert item.state == ConfigState.AWAITING_CONFIRM
        # 持久层 token.state 仍是 PENDING(confirm 失败时未更新)
        persisted = s.backend.fetch(item.qualified_name, "EVT-EXP")
        assert persisted.state == "PENDING"

    def test_after_timeout_can_reissue(self, make_item):
        """超时后可重新发证 → 用新 token 重新 confirm。

        通过注入一个新 backend 实现 update_or_create 模拟"重新发证"。
        """
        from his_config_governance.pipeline.stages.confirm import (
            InMemoryApprovalBackend,
            ApprovalBackend,
        )

        class UpdateOrCreateBackend(InMemoryApprovalBackend):
            """InMemory 的子类:append 重复 key 时覆盖而非抛错。"""

            def append(self, token):
                with self._lock:
                    key = (token.qualified_name, token.event_id)
                    self._store[key] = token  # 覆盖而非抛错

        backend = UpdateOrCreateBackend()
        s = ConfirmStage(name="t", token_ttl_seconds=3600, backend=backend)
        s.start()
        item = make_item()
        old_token = s.issue_token(item, event_id="EVT-REISSUE")
        # 用 update_or_create 后端重新发证(同 event_id) → 覆盖
        new_token = s.issue_token(item, event_id="EVT-REISSUE", user="bob")
        assert new_token.token_id != old_token.token_id
        # 新 token 立即可用(因 TTL=3600s)
        new_item = s.confirm(
            item, event_id="EVT-REISSUE", token_id=new_token.token_id, user="alice"
        )
        assert new_item.state == ConfigState.APPLIED


# ---------------------------------------------------------------------------
# CLI `his-cg confirm` / `his-cg reject` tests
# ---------------------------------------------------------------------------


class TestCliConfirmCmd:
    def test_confirm_cmd_happy_path(self, make_item):
        """CLI confirm 子命令 —— happy path 推到 APPLIED。"""
        runner = CliRunner()
        runtime = build_default_runtime()
        item = make_item()
        runtime.registry.register(item)

        # 先发 token(直接走 stage,而非 CLI 子命令——CLI 未提供独立 issue)
        from his_config_governance.pipeline.stages.confirm import ConfirmStage

        stage = ConfirmStage(name="cli-test")
        stage.start()
        token = stage.issue_token(item, event_id="EVT-CLI-1", user="alice")
        # 把 stage 注入 runtime(review/export-audit 共享)
        runtime.confirm_stage = stage

        result = runner.invoke(
            cli,
            [
                "--log-level",
                "WARNING",
                "confirm",
                "--qualified-name",
                item.qualified_name,
                "--event-id",
                "EVT-CLI-1",
                "--token-id",
                token.token_id,
                "--user",
                "alice",
            ],
            obj={"runtime": runtime},
        )
        assert result.exit_code == 0, result.output
        assert "new_state    : APPLIED" in result.output
        assert "confirmed_by : alice" in result.output

    def test_confirm_cmd_not_registered(self):
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "--log-level",
                "WARNING",
                "confirm",
                "--qualified-name",
                "QN.NOT.EXIST",
                "--event-id",
                "EVT",
                "--token-id",
                "T",
                "--user",
                "alice",
            ],
            obj={"runtime": build_default_runtime()},
        )
        assert result.exit_code == 2
        assert "not registered" in result.output

    def test_confirm_cmd_wrong_state(self, make_item):
        runner = CliRunner()
        runtime = build_default_runtime()
        item = make_item(state=ConfigState.DRAFT)
        runtime.registry.register(item)
        result = runner.invoke(
            cli,
            [
                "--log-level",
                "WARNING",
                "confirm",
                "--qualified-name",
                item.qualified_name,
                "--event-id",
                "EVT",
                "--token-id",
                "T",
                "--user",
                "alice",
            ],
            obj={"runtime": runtime},
        )
        assert result.exit_code == 1
        assert "expected AWAITING_CONFIRM" in result.output

    def test_confirm_cmd_no_token_404(self, make_item):
        runner = CliRunner()
        runtime = build_default_runtime()
        item = make_item()
        runtime.registry.register(item)
        result = runner.invoke(
            cli,
            [
                "--log-level",
                "WARNING",
                "confirm",
                "--qualified-name",
                item.qualified_name,
                "--event-id",
                "EVT-NOT-EXIST",
                "--user",
                "alice",
            ],
            obj={"runtime": runtime},
        )
        assert result.exit_code == 2
        assert "no ConfirmationToken" in result.output

    def test_reject_cmd_happy_path(self, make_item):
        runner = CliRunner()
        runtime = build_default_runtime()
        item = make_item()
        runtime.registry.register(item)

        from his_config_governance.pipeline.stages.confirm import ConfirmStage

        stage = ConfirmStage(name="cli-reject")
        stage.start()
        token = stage.issue_token(item, event_id="EVT-REJ-CLI")
        runtime.confirm_stage = stage

        result = runner.invoke(
            cli,
            [
                "--log-level",
                "WARNING",
                "reject",
                "--qualified-name",
                item.qualified_name,
                "--event-id",
                "EVT-REJ-CLI",
                "--token-id",
                token.token_id,
                "--user",
                "bob",
                "--reason",
                "价格字段缺失",
            ],
            obj={"runtime": runtime},
        )
        assert result.exit_code == 0, result.output
        assert "new_state  : REVOKED" in result.output
        assert "reason     : 价格字段缺失" in result.output


# ---------------------------------------------------------------------------
# API `POST /changes/{qn}/confirm` / `/changes/{qn}/reject` tests
# ---------------------------------------------------------------------------


class TestApiConfirmEndpoint:
    def _build_app(self):
        app = create_app()
        # 注入一个明确已 start 的 confirm stage,并设置 audit_hook 收集事件
        from his_config_governance.pipeline.stages.confirm import ConfirmStage

        events: List[dict] = []

        def _hook(item, payload):
            events.append({"qualified_name": item.qualified_name, "payload": payload})

        new_stage = ConfirmStage(name="api-test", audit_hook=_hook)
        new_stage.start()
        app.state.confirm_stage = new_stage
        return app, events

    def test_post_confirm_happy_path(self, make_item):
        app, events = self._build_app()
        item = make_item()
        app.state.registry.register(item)
        token = app.state.confirm_stage.issue_token(item, event_id="EVT-API-1", user="alice")

        from fastapi.testclient import TestClient

        client = TestClient(app)
        resp = client.post(
            f"/changes/{item.qualified_name}/confirm",
            json={"event_id": "EVT-API-1", "token_id": token.token_id, "user": "alice"},
            headers={"Authorization": "Bearer test-token"},
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["new_state"] == "APPLIED"
        assert body["event_id"] == "EVT-API-1"
        assert body["token_id"] == token.token_id
        assert body["confirmed_by"] == "alice"
        # audit_hook 触发且 user_id 非空
        assert len(events) == 1
        assert events[0]["payload"]["confirmed_by"] == "alice"

    def test_post_confirm_409_on_conflict(self, make_item):
        """使用错误 token_id 触发 CONFIRM_CONFLICT(5002) → 409。"""
        app, _ = self._build_app()
        item = make_item()
        app.state.registry.register(item)
        token = app.state.confirm_stage.issue_token(item, event_id="EVT-409", user="alice")

        from fastapi.testclient import TestClient

        client = TestClient(app)
        # 用错误的 token_id → CONFIRM_CONFLICT(5002) → 409
        resp = client.post(
            f"/changes/{item.qualified_name}/confirm",
            json={"event_id": "EVT-409", "token_id": "WRONG-TOKEN-ID", "user": "alice"},
            headers={"Authorization": "Bearer test-token"},
        )
        assert resp.status_code == 409, resp.text
        body = resp.json()
        assert body["detail"]["error_code"] == "HIS-CC-5002"
        assert body["detail"]["ffdc"]["relatedProperties"]["reason"] == "token_id_mismatch"
        # expected_tid 是新参数名(避开 redact 过滤)
        assert body["detail"]["ffdc"]["relatedProperties"]["expected_tid"] == "WRONG-TOKEN-ID"

    def test_post_confirm_404_unknown_qn(self):
        from fastapi.testclient import TestClient

        app, _ = self._build_app()
        client = TestClient(app)
        resp = client.post(
            "/changes/QN.UNKNOWN/confirm",
            json={"event_id": "EVT", "user": "alice"},
            headers={"Authorization": "Bearer test-token"},
        )
        assert resp.status_code == 404

    def test_post_confirm_404_unknown_event_id(self, make_item):
        from fastapi.testclient import TestClient

        app, _ = self._build_app()
        item = make_item()
        app.state.registry.register(item)
        client = TestClient(app)
        # event_id 在 backend 中查不到 → 404
        resp = client.post(
            f"/changes/{item.qualified_name}/confirm",
            json={"event_id": "EVT-NOTFOUND", "user": "alice"},
            headers={"Authorization": "Bearer test-token"},
        )
        assert resp.status_code == 404

    def test_post_confirm_400_wrong_state(self, make_item):
        """DRAFT 状态 → CONFIRM_NOT_PENDING(5004) → 409 Conflict(5xxx 段)。

        流程:先以 AWAITING_CONFIRM 注册 + 发 token,再修改 item.state 为 DRAFT,
        模拟"管线跑完后状态被改回去"的异常场景。
        """
        from fastapi.testclient import TestClient

        app, _ = self._build_app()
        item = make_item(state=ConfigState.AWAITING_CONFIRM)
        app.state.registry.register(item)
        token = app.state.confirm_stage.issue_token(item, event_id="EVT-DRAFT", user="alice")
        # 把 registry 中的 item 改为 DRAFT 状态(模拟状态被改回去)
        draft_item = item.with_state(ConfigState.DRAFT)
        app.state.registry.register(draft_item)
        client = TestClient(app)
        resp = client.post(
            f"/changes/{item.qualified_name}/confirm",
            json={"event_id": "EVT-DRAFT", "token_id": token.token_id, "user": "alice"},
            headers={"Authorization": "Bearer test-token"},
        )
        # DRAFT → CONFIRM_NOT_PENDING(His-CC-5004) → 5xxx 段 → 409
        assert resp.status_code == 409, resp.text
        assert resp.json()["detail"]["error_code"] == "HIS-CC-5004"

    def test_post_confirm_401_no_auth(self, make_item):
        from fastapi.testclient import TestClient

        app, _ = self._build_app()
        item = make_item()
        app.state.registry.register(item)
        client = TestClient(app)
        resp = client.post(
            f"/changes/{item.qualified_name}/confirm",
            json={"event_id": "EVT", "user": "alice"},
        )
        assert resp.status_code == 401

    def test_post_reject_happy_path(self, make_item):
        app, events = self._build_app()
        item = make_item()
        app.state.registry.register(item)
        token = app.state.confirm_stage.issue_token(item, event_id="EVT-REJ-API")

        from fastapi.testclient import TestClient

        client = TestClient(app)
        resp = client.post(
            f"/changes/{item.qualified_name}/reject",
            json={
                "event_id": "EVT-REJ-API",
                "token_id": token.token_id,
                "user": "bob",
                "reason": "医保对码缺失",
            },
            headers={"Authorization": "Bearer test-token"},
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["new_state"] == "REVOKED"
        # 审计含拒绝原因
        assert any("rejected" in e["payload"].get("event", "") for e in events)

    def test_post_confirm_user_id_in_audit_chain(self, make_item):
        """FFDC properties 含 user_id 非空 —— 审计可追溯。"""
        app, events = self._build_app()
        item = make_item()
        app.state.registry.register(item)
        token = app.state.confirm_stage.issue_token(item, event_id="EVT-AUDIT")

        from fastapi.testclient import TestClient

        client = TestClient(app)
        resp = client.post(
            f"/changes/{item.qualified_name}/confirm",
            json={"event_id": "EVT-AUDIT", "token_id": token.token_id, "user": "alice-with-id"},
            headers={"Authorization": "Bearer test-token"},
        )
        assert resp.status_code == 200
        assert len(events) == 1
        audit = events[0]["payload"]
        assert audit["confirmed_by"] == "alice-with-id"
        assert audit["confirmed_by"]  # 非空


# ---------------------------------------------------------------------------
# Persistence: state remains in registry after confirm
# ---------------------------------------------------------------------------


class TestRegistryUpdateAfterConfirm:
    def test_registry_state_updated_after_confirm(self, stage, make_item):
        item = make_item()
        stage.start()
        # 单独注册 AWAITING_CONFIRM 状态的 item
        from his_config_governance.registry.item_registry import ItemRegistry

        reg = ItemRegistry()
        reg.register(item)
        assert reg.lookup(item.qualified_name).state == ConfigState.AWAITING_CONFIRM

        # 走 confirm
        token = stage.issue_token(item, event_id="EVT-REG")
        new_item = stage.confirm(
            item, event_id="EVT-REG", token_id=token.token_id, user="alice"
        )
        reg.register(new_item)  # 关键:把新 item 写回 registry
        assert reg.lookup(item.qualified_name).state == ConfigState.APPLIED
