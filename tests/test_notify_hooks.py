"""Task 29 — 通知钩子测试(webhook + in-process + HMAC + 重试 + 升级人工 + FFDC)。

覆盖范围:
1. `NotificationEvent` 数据类 & 状态 -> 事件类型映射。
2. `Webhook` 校验 + HMAC 签名。
3. `_backoff_delay` 退避公式 + jitter + 封顶。
4. `WebhookDispatcher`:去重 + 重试 + 成功 / 失败路径 + 审计写盘。
5. `InProcessNotifier`:同步 / 异步订阅 + 失败隔离 + 去重 + 订阅者事件过滤。
6. `build_pipeline_notify_hook` + `pipeline_connector._fire_notify_hook`
   端到端集成(状态推进到 APPLIED/REVOKED/AWAITING_HUMAN_RETRY 触发通知)。
7. `register_builtin_subscribers` + 邮件 / 工单占位订阅者。
8. `emit_notification` 统一入口(webhook + in-process 同发)。
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import random
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import patch

import pytest

# ---------------------------------------------------------------------------
# imports
# ---------------------------------------------------------------------------

from his_config_governance.audit.audit_log import (
    InMemoryAuditLogBackend,
    get_audit_chain,
    reset_default_backend,
    set_default_backend,
)
from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.notify import (
    DispatchResult,
    EmailNotificationSubscriber,
    InProcessNotifier,
    NotificationEvent,
    NotifyEventType,
    Webhook,
    WebhookDispatcher,
    WorkOrderSubscriber,
    build_pipeline_notify_hook,
    emit_notification,
    register_builtin_subscribers,
    reset_default_notifier,
)
from his_config_governance.notify.hooks import (
    _backoff_delay,
    get_default_notifier,
)


# ---------------------------------------------------------------------------
# 共用 fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def price_item() -> ConfigItem:
    """基础 PRICE ConfigItem —— DRAFT 状态,用于触发管线。"""
    return ConfigItem(
        qualified_name="EXAMPLE_PRICE.NOTIFY_TEST.001",
        kind=HisConfigItemKind.PRICE,
        state=ConfigState.DRAFT,
        payload={
            "item_code": "EXAMPLE_NOTIFY_001",
            "name": "脱敏价表测试项",
            "unit_price": "100.00",
        },
    )


@pytest.fixture
def isolated_audit_backend_local() -> Any:
    """本文件专用 audit backend —— 避免污染其他模块共享 fixture。"""
    backend = InMemoryAuditLogBackend()
    set_default_backend(backend)
    try:
        yield backend
    finally:
        reset_default_backend()


@pytest.fixture(autouse=True)
def _reset_default_notifier() -> Any:
    """每个测试都重置默认 notifier(防止跨测试串扰)。"""
    reset_default_notifier()
    try:
        yield
    finally:
        reset_default_notifier()


def _walk_to(pipeline, item: ConfigItem, target: ConfigState) -> ConfigItem:
    """沿合法路径推进到 target(测试用,不走 stage)。

    路径:
    - APPLIED: DRAFT → COMPLIANCE_OK → IMPACT_OK → DRYRUN_OK → AWAITING_CONFIRM → APPLIED
    - REVOKED: DRAFT → REVOKED(直接)
    - AWAITING_HUMAN_RETRY: DRAFT → AWAITING_HUMAN_RETRY(直接)
    - 中间状态:走最短路径。
    """
    paths = {
        ConfigState.DRAFT: [],
        ConfigState.COMPLIANCE_OK: [ConfigState.COMPLIANCE_OK],
        ConfigState.IMPACT_OK: [ConfigState.COMPLIANCE_OK, ConfigState.IMPACT_OK],
        ConfigState.DRYRUN_OK: [
            ConfigState.COMPLIANCE_OK, ConfigState.IMPACT_OK, ConfigState.DRYRUN_OK,
        ],
        ConfigState.AWAITING_CONFIRM: [
            ConfigState.COMPLIANCE_OK, ConfigState.IMPACT_OK,
            ConfigState.DRYRUN_OK, ConfigState.AWAITING_CONFIRM,
        ],
        ConfigState.AWAITING_HUMAN_RETRY: [ConfigState.AWAITING_HUMAN_RETRY],
        ConfigState.APPLIED: [
            ConfigState.COMPLIANCE_OK, ConfigState.IMPACT_OK, ConfigState.DRYRUN_OK,
            ConfigState.AWAITING_CONFIRM, ConfigState.APPLIED,
        ],
        ConfigState.REVOKED: [ConfigState.REVOKED],
    }
    current = item
    for state in paths[target]:
        current = pipeline._push_state(current, state)
    return current


# ===========================================================================
# 1. NotificationEvent 数据类 & 状态映射
# ===========================================================================


class TestNotificationEvent:
    def test_from_state_transition_applied(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        assert evt.event_type == NotifyEventType.CHANGE_APPLIED
        assert evt.state == "APPLIED"
        assert evt.qualified_name == price_item.qualified_name
        assert evt.payload["kind"] == "PRICE"

    def test_from_state_transition_revoked(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.REVOKED)
        assert evt is not None
        assert evt.event_type == NotifyEventType.CHANGE_REVOKED

    def test_from_state_transition_awaiting_human(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.AWAITING_HUMAN_RETRY,
        )
        assert evt is not None
        assert evt.event_type == NotifyEventType.CHANGE_AWAITING_HUMAN

    @pytest.mark.parametrize("state", [
        ConfigState.DRAFT,
        ConfigState.COMPLIANCE_OK,
        ConfigState.IMPACT_OK,
        ConfigState.DRYRUN_OK,
        ConfigState.AWAITING_CONFIRM,
    ])
    def test_from_state_transition_no_notify(self, price_item: ConfigItem, state: ConfigState) -> None:
        """非触发状态返回 None —— 不生成通知事件。"""
        assert NotificationEvent.from_state_transition(price_item, state=state) is None

    def test_event_id_default_uuid4(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        assert len(evt.event_id) == 36  # uuid4 with hyphens

    def test_event_id_injectable(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.APPLIED, event_id="fixed-id-001",
        )
        assert evt is not None
        assert evt.event_id == "fixed-id-001"

    def test_extra_payload_merged(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(
            price_item,
            state=ConfigState.APPLIED,
            extra_payload={"timeline": ["DRAFT", "APPLIED"], "actor": "price-admin"},
        )
        assert evt is not None
        assert evt.payload["timeline"] == ["DRAFT", "APPLIED"]
        assert evt.payload["actor"] == "price-admin"
        assert evt.payload["kind"] == "PRICE"  # 原有字段保留

    def test_parent_event_id(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(
            price_item,
            state=ConfigState.APPLIED,
            parent_event_id="parent-uuid-1234",
        )
        assert evt is not None
        assert evt.parent_event_id == "parent-uuid-1234"

    def test_to_json_roundtrip(self, price_item: ConfigItem) -> None:
        evt = NotificationEvent.from_state_transition(
            price_item,
            state=ConfigState.APPLIED,
            event_id="fixed-id-002",
        )
        assert evt is not None
        js = evt.to_json()
        data = json.loads(js)
        assert data["event_type"] == "change.applied"
        assert data["qualified_name"] == price_item.qualified_name
        assert data["event_id"] == "fixed-id-002"


# ===========================================================================
# 2. NotifyEventType.from_state 显式映射
# ===========================================================================


class TestNotifyEventTypeFromState:
    @pytest.mark.parametrize("state,expected", [
        (ConfigState.APPLIED, NotifyEventType.CHANGE_APPLIED),
        (ConfigState.REVOKED, NotifyEventType.CHANGE_REVOKED),
        (ConfigState.AWAITING_HUMAN_RETRY, NotifyEventType.CHANGE_AWAITING_HUMAN),
    ])
    def test_known_mapping(self, state: ConfigState, expected: NotifyEventType) -> None:
        assert NotifyEventType.from_state(state) == expected

    @pytest.mark.parametrize("state", [
        ConfigState.DRAFT,
        ConfigState.COMPLIANCE_OK,
        ConfigState.IMPACT_OK,
        ConfigState.DRYRUN_OK,
        ConfigState.AWAITING_CONFIRM,
    ])
    def test_unknown_returns_none(self, state: ConfigState) -> None:
        assert NotifyEventType.from_state(state) is None

    def test_audit_message_id_unique(self) -> None:
        ids = {e.audit_message_id for e in NotifyEventType}
        # CHANGE_APPLIED + CHANGE_REVOKED 共用 HIS-CC-9201;
        # CHANGE_FAILED + CHANGE_AWAITING_HUMAN 共用 HIS-CC-9202
        # 即只有 2 个唯一 messageId
        assert ids == {"HIS-CC-9201", "HIS-CC-9202"}

    def test_is_failure(self) -> None:
        assert NotifyEventType.CHANGE_FAILED.is_failure
        assert NotifyEventType.CHANGE_AWAITING_HUMAN.is_failure
        assert not NotifyEventType.CHANGE_APPLIED.is_failure
        assert not NotifyEventType.CHANGE_REVOKED.is_failure


# ===========================================================================
# 3. Webhook 配置 + HMAC 签名
# ===========================================================================


class TestWebhookConfig:
    def test_basic_construction(self) -> None:
        w = Webhook(url="https://example.local/hook")
        assert w.url == "https://example.local/hook"
        assert w.secret == ""
        assert w.events == ()
        assert w.max_attempts == 3

    def test_accepts_empty_events_means_all(self) -> None:
        w = Webhook(url="https://example.local/hook")
        assert w.accepts(NotifyEventType.CHANGE_APPLIED)
        assert w.accepts(NotifyEventType.CHANGE_REVOKED)

    def test_accepts_filtered_events(self) -> None:
        w = Webhook(
            url="https://example.local/hook",
            events=(NotifyEventType.CHANGE_APPLIED,),
        )
        assert w.accepts(NotifyEventType.CHANGE_APPLIED)
        assert not w.accepts(NotifyEventType.CHANGE_REVOKED)

    def test_invalid_url_empty(self) -> None:
        with pytest.raises(ConfigChangeException) as ei:
            Webhook(url="")
        assert ei.value.error_code.name == "INTERNAL_ERROR"

    def test_invalid_url_scheme(self) -> None:
        with pytest.raises(ConfigChangeException) as ei:
            Webhook(url="ftp://example.local/")
        assert "invalid_scheme" in str(ei.value.properties.get("reason", ""))

    def test_invalid_max_attempts(self) -> None:
        with pytest.raises(ConfigChangeException):
            Webhook(url="https://example.local/hook", max_attempts=0)

    def test_invalid_base_delay(self) -> None:
        with pytest.raises(ConfigChangeException):
            Webhook(url="https://example.local/hook", base_delay_seconds=-1.0)

    def test_hmac_sign_no_secret(self) -> None:
        w = Webhook(url="https://example.local/hook")
        assert w.sign(b"hello") == ""

    def test_hmac_sign_with_secret(self) -> None:
        w = Webhook(url="https://example.local/hook", secret="shared-secret")
        sig = w.sign(b"hello")
        expected = "sha256=" + hmac.new(
            b"shared-secret", b"hello", hashlib.sha256,
        ).hexdigest()
        assert sig == expected
        # 校验:用同一 secret 校验,签名一致
        assert hmac.compare_digest(sig, expected)


# ===========================================================================
# 4. 退避公式
# ===========================================================================


class TestBackoffDelay:
    def test_formula_base_2_attempt(self) -> None:
        # attempt=0 -> base * 1
        # attempt=1 -> base * 2
        # attempt=2 -> base * 4
        delay = _backoff_delay(
            2,
            base_delay_seconds=1.0,
            max_delay_seconds=100.0,
            jitter=False,
        )
        assert delay == 4.0

    def test_capped_at_max_delay(self) -> None:
        # attempt=10 -> base * 1024 = 1024 > max=8 → capped
        delay = _backoff_delay(
            10,
            base_delay_seconds=1.0,
            max_delay_seconds=8.0,
            jitter=False,
        )
        assert delay == 8.0

    def test_jitter_within_range(self) -> None:
        rng = random.Random(42)
        delay = _backoff_delay(
            1,
            base_delay_seconds=1.0,
            max_delay_seconds=100.0,
            jitter=True,
            rng=rng,
        )
        # attempt=1 -> 2.0 + jitter in [0, 1.0)
        assert 2.0 <= delay < 3.0

    def test_negative_attempt_clamped(self) -> None:
        delay = _backoff_delay(
            -5,
            base_delay_seconds=2.0,
            max_delay_seconds=100.0,
            jitter=False,
        )
        assert delay == 2.0  # clamped to attempt=0 -> 2.0

    def test_deterministic_with_seed(self) -> None:
        rng_a = random.Random(2024)
        rng_b = random.Random(2024)
        d1 = _backoff_delay(
            3,
            base_delay_seconds=1.0,
            max_delay_seconds=100.0,
            rng=rng_a,
        )
        d2 = _backoff_delay(
            3,
            base_delay_seconds=1.0,
            max_delay_seconds=100.0,
            rng=rng_b,
        )
        assert d1 == d2


# ===========================================================================
# 5. WebhookDispatcher
# ===========================================================================


def _mock_http_post(
    responses: List[Tuple[int, Dict[str, str]]],
    *,
    fail_first_n: int = 0,
):
    """构造一个 mock http_post —— 第 N+1 次之后才返回成功。"""
    call_log: List[Tuple[str, bytes, Dict[str, str], float]] = []
    state = {"count": 0}

    def post(url, body, headers, timeout):
        call_log.append((url, body, dict(headers), timeout))
        state["count"] += 1
        if state["count"] <= fail_first_n:
            return 0, {}  # 网络错误
        if responses:
            return responses[0]
        return 200, {}

    return post, call_log


class TestWebhookDispatcherDedup:
    def test_dedup_same_event(self, price_item: ConfigItem) -> None:
        hook = Webhook(url="https://example.local/hook")
        dispatcher = WebhookDispatcher(hooks=[hook])
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None

        # 第一次 dispatch:返回 1 个 result
        r1 = dispatcher.dispatch(evt)
        assert len(r1) == 1
        assert dispatcher.seen_size() == 1

        # 第二次 dispatch 同 event:dedup 命中,返回空
        r2 = dispatcher.dispatch(evt)
        assert r2 == []
        assert dispatcher.seen_size() == 1  # 不重复记录

    def test_dedup_per_event_id(self, price_item: ConfigItem) -> None:
        hook = Webhook(url="https://example.local/hook")
        dispatcher = WebhookDispatcher(hooks=[hook])
        evt1 = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.APPLIED, event_id="evt-1",
        )
        evt2 = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.APPLIED, event_id="evt-2",
        )
        assert evt1 is not None and evt2 is not None
        assert len(dispatcher.dispatch(evt1)) == 1
        assert len(dispatcher.dispatch(evt2)) == 1
        assert dispatcher.seen_size() == 2

    def test_clear_seen(self, price_item: ConfigItem) -> None:
        hook = Webhook(url="https://example.local/hook")
        dispatcher = WebhookDispatcher(hooks=[hook])
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        dispatcher.dispatch(evt)
        assert dispatcher.seen_size() == 1
        dispatcher.clear_seen()
        assert dispatcher.seen_size() == 0


class TestWebhookDispatcherSuccess:
    def test_happy_path(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(url="https://example.local/hook", max_attempts=3)
        post, log = _mock_http_post([(200, {})])
        dispatcher = WebhookDispatcher(hooks=[hook], http_post=post)

        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results = dispatcher.dispatch(evt)

        assert len(results) == 1
        r = results[0]
        assert r.success
        assert r.attempts == 1
        assert r.last_status_code == 200
        assert r.delivered_at is not None
        assert len(log) == 1
        # 验证请求头
        _url, _body, headers, _timeout = log[0]
        assert headers["X-HIS-CG-Event"] == "change.applied"
        assert headers["X-HIS-CG-Qualified-Name"] == price_item.qualified_name
        assert headers["X-HIS-CG-Event-Id"] == evt.event_id
        assert headers["X-HIS-CG-Delivery-Attempt"] == "1"
        assert headers["Content-Type"] == "application/json; charset=utf-8"

    def test_hmac_signature_in_header(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(
            url="https://example.local/hook", secret="secret-key-001",
        )
        post, log = _mock_http_post([(200, {})])
        dispatcher = WebhookDispatcher(hooks=[hook], http_post=post)

        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        dispatcher.dispatch(evt)

        _url, body, headers, _ = log[0]
        expected_sig = "sha256=" + hmac.new(
            b"secret-key-001", body, hashlib.sha256,
        ).hexdigest()
        assert headers["X-HIS-CG-Signature"] == expected_sig

    def test_no_signature_when_no_secret(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(url="https://example.local/hook")
        post, log = _mock_http_post([(200, {})])
        dispatcher = WebhookDispatcher(hooks=[hook], http_post=post)
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        dispatcher.dispatch(evt)
        _url, _body, headers, _ = log[0]
        assert "X-HIS-CG-Signature" not in headers


class TestWebhookDispatcherRetry:
    def test_retry_then_success(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(
            url="https://example.local/hook",
            max_attempts=3,
            base_delay_seconds=0.0,  # 跳过 sleep
            max_delay_seconds=0.0,
        )
        # 第 1 次失败(500),第 2 次成功(200)
        post, log = _mock_http_post([(500, {})], fail_first_n=1)
        # 但 mock 实际是 fail_first_n=1 → 前 1 次返 (0,{}) → 第 2 次返 (500, {})
        # 这里我们想要:第 1 次返 500 → 第 2 次返 200
        # 重写 mock:
        state = {"count": 0}

        def post2(url, body, headers, timeout):
            log.append((url, body, dict(headers), timeout))
            state["count"] += 1
            if state["count"] == 1:
                return 500, {}
            return 200, {}

        dispatcher = WebhookDispatcher(
            hooks=[hook], http_post=post2,
            sleep_fn=lambda s: None,  # 跳过 sleep
        )
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results = dispatcher.dispatch(evt)
        assert len(results) == 1
        assert results[0].success
        assert results[0].attempts == 2
        assert results[0].last_status_code == 200

    def test_retry_exhausted(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(
            url="https://example.local/hook",
            max_attempts=3,
            base_delay_seconds=0.0,
            max_delay_seconds=0.0,
        )
        post, _log = _mock_http_post([(500, {})])
        dispatcher = WebhookDispatcher(
            hooks=[hook], http_post=post,
            sleep_fn=lambda s: None,
        )
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results = dispatcher.dispatch(evt)
        assert len(results) == 1
        r = results[0]
        assert not r.success
        assert r.attempts == 3
        assert r.last_status_code == 500
        assert "http_status_500" in (r.failure_reason or "")

    def test_network_error_zero_status(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(url="https://example.local/hook", max_attempts=2)
        post, _log = _mock_http_post([(0, {})])
        dispatcher = WebhookDispatcher(
            hooks=[hook], http_post=post,
            sleep_fn=lambda s: None,
        )
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results = dispatcher.dispatch(evt)
        assert len(results) == 1
        r = results[0]
        assert not r.success
        assert r.last_status_code == 0
        assert "exception" in (r.failure_reason or "") or r.failure_reason == "unknown"


class TestWebhookDispatcherAudit:
    def test_success_writes_audit(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(url="https://example.local/hook")
        post, _ = _mock_http_post([(200, {})])
        dispatcher = WebhookDispatcher(hooks=[hook], http_post=post)

        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        dispatcher.dispatch(evt)

        chain = get_audit_chain(evt.qualified_name)
        notify_codes = [e.messageId for e in chain if e.messageId.startswith("HIS-CC-92")]
        assert "HIS-CC-9201" in notify_codes

    def test_failure_writes_audit(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        hook = Webhook(
            url="https://example.local/hook", max_attempts=1,
            base_delay_seconds=0.0, max_delay_seconds=0.0,
        )
        post, _ = _mock_http_post([(500, {})])
        dispatcher = WebhookDispatcher(hooks=[hook], http_post=post)
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        dispatcher.dispatch(evt)

        chain = get_audit_chain(evt.qualified_name)
        notify_codes = [e.messageId for e in chain if e.messageId.startswith("HIS-CC-92")]
        assert "HIS-CC-9202" in notify_codes


class TestWebhookDispatcherMultiHooks:
    def test_multiple_hooks_all_dispatched(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        h1 = Webhook(url="https://example.local/h1")
        h2 = Webhook(url="https://example.local/h2")
        h3 = Webhook(
            url="https://example.local/h3",
            events=(NotifyEventType.CHANGE_REVOKED,),  # 不订阅 APPLIED
        )
        dispatcher = WebhookDispatcher(hooks=[h1, h2, h3])
        post, log = _mock_http_post([(200, {})])
        dispatcher._http_post = post  # type: ignore[attr-defined]

        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results = dispatcher.dispatch(evt)
        assert len(results) == 2  # h3 不订阅 APPLIED → 跳过
        urls = {h.url for h, _ in [(h1, None), (h2, None)]}
        assert len(log) == 2  # 只请求 h1 + h2

    def test_register_and_unregister(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        dispatcher = WebhookDispatcher()
        h1 = Webhook(url="https://example.local/h1")
        dispatcher.register(h1)
        assert len(dispatcher.list_hooks()) == 1
        dispatcher.unregister(h1.url)
        assert len(dispatcher.list_hooks()) == 0

    def test_failure_of_one_does_not_block_others(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        h_fail = Webhook(
            url="https://example.local/fail",
            max_attempts=1, base_delay_seconds=0.0, max_delay_seconds=0.0,
        )
        h_ok = Webhook(url="https://example.local/ok", max_attempts=1)
        dispatcher = WebhookDispatcher(hooks=[h_fail, h_ok])

        # 按 url 区分:fail 返 500, ok 返 200
        def post(url, body, headers, timeout):
            if "fail" in url:
                return 500, {}
            return 200, {}

        dispatcher._http_post = post  # type: ignore[attr-defined]
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results = dispatcher.dispatch(evt)
        assert len(results) == 2
        # 第一个(fail)失败,第二个(ok)成功
        ok_results = [r for r in results if r.success]
        fail_results = [r for r in results if not r.success]
        assert len(ok_results) == 1
        assert len(fail_results) == 1


# ===========================================================================
# 6. InProcessNotifier
# ===========================================================================


class TestInProcessNotifierSync:
    def test_subscribe_and_publish(self, price_item: ConfigItem) -> None:
        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []

        def handler(evt: NotificationEvent) -> None:
            received.append(evt)

        notifier.subscribe("test", handler)
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        delivered = notifier.publish(evt)
        assert delivered == 1
        assert len(received) == 1
        assert received[0].event_id == evt.event_id

    def test_dedup_same_event(self, price_item: ConfigItem) -> None:
        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []

        notifier.subscribe("test", lambda e: received.append(e))
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None

        assert notifier.publish(evt) == 1
        assert notifier.publish(evt) == 0  # dedup 命中
        assert len(received) == 1

    def test_accepted_events_filter(self, price_item: ConfigItem) -> None:
        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []

        notifier.subscribe(
            "test",
            lambda e: received.append(e),
            accepted_events=[NotifyEventType.CHANGE_APPLIED],
        )

        applied_evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.APPLIED, event_id="evt-applied",
        )
        revoked_evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.REVOKED, event_id="evt-revoked",
        )
        assert applied_evt is not None and revoked_evt is not None

        # 订阅者只接受 APPLIED
        d1 = notifier.publish(applied_evt)
        d2 = notifier.publish(revoked_evt)
        assert d1 == 1
        assert d2 == 0  # 过滤
        assert len(received) == 1

    def test_failure_isolated(self, price_item: ConfigItem) -> None:
        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []

        def failing_handler(evt: NotificationEvent) -> None:
            raise RuntimeError("boom")

        notifier.subscribe("failing", failing_handler)
        notifier.subscribe("ok", lambda e: received.append(e))

        evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.APPLIED, event_id="evt-fail-iso",
        )
        assert evt is not None
        delivered = notifier.publish(evt)
        # 两个订阅者都被调用,失败者计 failure 但不抛
        assert delivered == 2
        assert notifier.subscriber_failures("failing") == 1
        assert len(received) == 1

    def test_unsubscribe(self) -> None:
        notifier = InProcessNotifier()
        notifier.subscribe("test", lambda e: None)
        assert "test" in notifier.list_subscribers()
        notifier.unsubscribe("test")
        assert "test" not in notifier.list_subscribers()


class TestInProcessNotifierAsync:
    def test_async_publish(self, price_item: ConfigItem) -> None:
        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []

        async def handler(evt: NotificationEvent) -> None:
            received.append(evt)

        notifier.subscribe_async("test", handler)
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None

        delivered = asyncio.run(notifier.publish_async(evt))
        assert delivered == 1
        assert len(received) == 1


# ===========================================================================
# 7. emit_notification 统一入口
# ===========================================================================


class TestEmitNotification:
    def test_webhook_and_inprocess_both(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        dispatcher = WebhookDispatcher(hooks=[Webhook(url="https://example.local/hook")])
        post, _ = _mock_http_post([(200, {})])
        dispatcher._http_post = post  # type: ignore[attr-defined]

        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []
        notifier.subscribe("test", lambda e: received.append(e))

        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results, delivered = emit_notification(evt, dispatcher=dispatcher, notifier=notifier)
        assert len(results) == 1
        assert results[0].success
        assert delivered == 1
        assert len(received) == 1

    def test_only_inprocess_when_no_dispatcher(
        self, price_item: ConfigItem,
    ) -> None:
        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []
        notifier.subscribe("test", lambda e: received.append(e))
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results, delivered = emit_notification(evt, dispatcher=None, notifier=notifier)
        assert results == []
        assert delivered == 1

    def test_only_webhook_when_notifier_empty(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        dispatcher = WebhookDispatcher(hooks=[Webhook(url="https://example.local/hook")])
        post, _ = _mock_http_post([(200, {})])
        dispatcher._http_post = post  # type: ignore[attr-defined]
        notifier = InProcessNotifier()  # 无订阅者
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        results, delivered = emit_notification(evt, dispatcher=dispatcher, notifier=notifier)
        assert len(results) == 1
        assert delivered == 0


# ===========================================================================
# 8. 内置占位订阅者
# ===========================================================================


class TestBuiltinSubscribers:
    def test_register_builtin(self, price_item: ConfigItem) -> None:
        notifier = InProcessNotifier()
        handles = register_builtin_subscribers(notifier)
        assert "email" in handles
        assert "work_order" in handles
        assert "email_placeholder" in notifier.list_subscribers()
        assert "work_order_placeholder" in notifier.list_subscribers()

        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        notifier.publish(evt)
        # 邮件 + 工单都收到
        assert len(handles["email"].sent_log) == 1
        assert len(handles["work_order"].ticket_log) == 1

    def test_email_subject_zh(self, price_item: ConfigItem) -> None:
        email = EmailNotificationSubscriber()
        applied_evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.APPLIED,
        )
        revoked_evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.REVOKED,
        )
        awaiting_evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.AWAITING_HUMAN_RETRY,
        )
        assert applied_evt and revoked_evt and awaiting_evt
        email(applied_evt)
        email(revoked_evt)
        email(awaiting_evt)
        subjects = [r["subject"] for r in email.sent_log]
        assert any("已生效" in s for s in subjects)
        assert any("已撤销" in s for s in subjects)
        assert any("等待人工处理" in s for s in subjects)

    def test_work_order_priority_awaiting_human(self, price_item: ConfigItem) -> None:
        wo = WorkOrderSubscriber()
        applied_evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.APPLIED, event_id="evt-ap",
        )
        awaiting_evt = NotificationEvent.from_state_transition(
            price_item, state=ConfigState.AWAITING_HUMAN_RETRY, event_id="evt-aw",
        )
        assert applied_evt and awaiting_evt
        wo(applied_evt)
        wo(awaiting_evt)
        assert wo.ticket_log[0]["priority"] == "NORMAL"
        assert wo.ticket_log[1]["priority"] == "HIGH"


# ===========================================================================
# 9. Pipeline notify hook 端到端集成
# ===========================================================================


class TestPipelineNotifyHook:
    """直接验证 `_fire_notify_hook` 与 `build_pipeline_notify_hook` 的端到端行为。

    这里我们不跑整套五阶段管线(那需要 confirm 等复杂状态机),
    只验证状态推进到 APPLIED/REVOKED/AWAITING_HUMAN_RETRY 时钩子触发。
    """

    def _make_pipeline_with_notify(self) -> Tuple[Any, List[Tuple[ConfigItem, ConfigState]]]:
        """构造一个最小管线(仅 notify hook,不跑 stages)。"""
        from his_config_governance.pipeline.pipeline_connector import (
            ConfigChangePipeline,
            PipelineRunResult,
        )

        events: List[Tuple[ConfigItem, ConfigState]] = []

        class _ProbePipeline(ConfigChangePipeline):
            def __init__(self) -> None:
                super().__init__(name="probe")

            def _run_sequential(self, item, timeline=None):
                return {}, item

        pipeline = _ProbePipeline()
        pipeline.register_notify_hook(
            lambda item, state: events.append((item, state))
        )
        return pipeline, events

    def test_applied_triggers_notify(self, price_item: ConfigItem) -> None:
        pipeline, events = self._make_pipeline_with_notify()
        # 中间状态推进(DRAFT → COMPLIANCE_OK → ... → AWAITING_CONFIRM) → 不触发
        _walk_to(pipeline, price_item, ConfigState.AWAITING_CONFIRM)
        assert len(events) == 0
        # 推到 APPLIED → 触发
        _walk_to(pipeline, price_item, ConfigState.APPLIED)
        # 多次推进中最后一次到 APPLIED 会触发 1 次
        applied_events = [e for e in events if e[1] == ConfigState.APPLIED]
        assert len(applied_events) == 1

    def test_revoked_triggers_notify(self, price_item: ConfigItem) -> None:
        pipeline, events = self._make_pipeline_with_notify()
        _walk_to(pipeline, price_item, ConfigState.REVOKED)
        assert len(events) == 1
        assert events[0][1] == ConfigState.REVOKED

    def test_awaiting_human_triggers_notify(self, price_item: ConfigItem) -> None:
        pipeline, events = self._make_pipeline_with_notify()
        _walk_to(pipeline, price_item, ConfigState.AWAITING_HUMAN_RETRY)
        assert len(events) == 1
        assert events[0][1] == ConfigState.AWAITING_HUMAN_RETRY

    @pytest.mark.parametrize("state", [
        ConfigState.COMPLIANCE_OK,
        ConfigState.IMPACT_OK,
        ConfigState.DRYRUN_OK,
        ConfigState.AWAITING_CONFIRM,
    ])
    def test_intermediate_states_no_notify(
        self, price_item: ConfigItem, state: ConfigState,
    ) -> None:
        """中间状态推进到该 state 时不触发通知(只 APPLIED/REVOKED/AWAITING_HUMAN_RETRY 触发)。

        注:DRAFT 跳过 —— 起点状态,不做跃迁。
        """
        pipeline, events = self._make_pipeline_with_notify()
        _walk_to(pipeline, price_item, state)
        # 走到该中间状态时不应触发任何通知
        assert events == []

    def test_hook_failure_does_not_break_push(
        self, price_item: ConfigItem,
    ) -> None:
        """hook 抛异常时 _push_state 仍正常返回新 ConfigItem。"""
        from his_config_governance.pipeline.pipeline_connector import (
            ConfigChangePipeline,
        )

        class _ProbePipeline(ConfigChangePipeline):
            def __init__(self) -> None:
                super().__init__(name="probe")

            def _run_sequential(self, item, timeline=None):
                return {}, item

        pipeline = _ProbePipeline()

        def bad_hook(item, state):
            raise RuntimeError("notify hook boom")

        pipeline.register_notify_hook(bad_hook)
        # 状态推进仍正常完成 —— 沿合法路径推到 APPLIED
        final = _walk_to(pipeline, price_item, ConfigState.APPLIED)
        assert final.state == ConfigState.APPLIED

    def test_build_pipeline_notify_hook_with_dispatcher(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        """build_pipeline_notify_hook 端到端:状态推进触发 webhook + 订阅者。"""
        dispatcher = WebhookDispatcher(hooks=[Webhook(url="https://example.local/hook")])
        post, _ = _mock_http_post([(200, {})])
        dispatcher._http_post = post  # type: ignore[attr-defined]

        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []
        notifier.subscribe("probe", lambda e: received.append(e))

        from his_config_governance.pipeline.pipeline_connector import (
            ConfigChangePipeline,
        )

        class _ProbePipeline(ConfigChangePipeline):
            def __init__(self) -> None:
                super().__init__(name="probe")

            def _run_sequential(self, item, timeline=None):
                return {}, item

        pipeline = _ProbePipeline()
        hook = build_pipeline_notify_hook(
            dispatcher=dispatcher,
            notifier=notifier,
        )
        pipeline.register_notify_hook(hook)

        # 推到 APPLIED → webhook + 订阅者都收到
        _walk_to(pipeline, price_item, ConfigState.APPLIED)
        assert len(received) == 1
        assert received[0].event_type == NotifyEventType.CHANGE_APPLIED
        # 审计链有 NOTIFY_WEBHOOK_OK
        chain = get_audit_chain(price_item.qualified_name)
        assert any(e.messageId == "HIS-CC-9201" for e in chain)

    def test_build_pipeline_notify_hook_intermediate_no_op(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        """build_pipeline_notify_hook 在中间状态直接返回 None event。"""
        dispatcher = WebhookDispatcher(hooks=[Webhook(url="https://example.local/hook")])
        notifier = InProcessNotifier()
        received: List[NotificationEvent] = []
        notifier.subscribe("probe", lambda e: received.append(e))

        hook = build_pipeline_notify_hook(dispatcher=dispatcher, notifier=notifier)
        # 直接调用 hook 到 COMPLIANCE_OK:应不触发任何通知
        hook(price_item, ConfigState.COMPLIANCE_OK)
        assert len(received) == 0


# ===========================================================================
# 10. 边界与异常路径
# ===========================================================================


class TestNotifyEdgeCases:
    def test_dispatcher_with_no_hooks(self, price_item: ConfigItem) -> None:
        """无 hook 时 dispatch 返回空列表。"""
        dispatcher = WebhookDispatcher()
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        assert dispatcher.dispatch(evt) == []

    def test_in_process_default_notifier_singleton(self) -> None:
        """get_default_notifier 返回单例。"""
        n1 = get_default_notifier()
        n2 = get_default_notifier()
        assert n1 is n2

    def test_reset_default_notifier(self) -> None:
        n1 = get_default_notifier()
        reset_default_notifier()
        n2 = get_default_notifier()
        assert n1 is not n2

    def test_http_post_exception_caught(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        """http_post 自身抛异常时,dispatcher 仍安全(不污染调用方)。"""
        hook = Webhook(
            url="https://example.local/hook",
            max_attempts=1, base_delay_seconds=0.0, max_delay_seconds=0.0,
        )

        def boom_post(url, body, headers, timeout):
            raise ConnectionError("simulated network down")

        dispatcher = WebhookDispatcher(hooks=[hook], http_post=boom_post)
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        # 不应抛
        results = dispatcher.dispatch(evt)
        assert len(results) == 1
        assert not results[0].success

    def test_audit_message_id_in_dispatcher_failure(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        """webhook 失败 → 审计写盘包含 failure_reason 与 attempts。"""
        hook = Webhook(
            url="https://example.local/hook",
            max_attempts=2,
            base_delay_seconds=0.0, max_delay_seconds=0.0,
        )

        def post(url, body, headers, timeout):
            return 0, {}  # 网络错误

        dispatcher = WebhookDispatcher(
            hooks=[hook], http_post=post,
            sleep_fn=lambda s: None,
        )
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None
        dispatcher.dispatch(evt)

        chain = get_audit_chain(evt.qualified_name)
        notify_entries = [e for e in chain if e.messageId == "HIS-CC-9202"]
        assert len(notify_entries) == 1
        e = notify_entries[0]
        assert e.properties["attempts"] == 2
        assert e.properties["webhook_url"] == "https://example.local/hook"
        assert "failure_reason" in e.properties

    def test_thread_safety_of_seen_set(
        self, price_item: ConfigItem, isolated_audit_backend_local,
    ) -> None:
        """并发 dispatch 同 event 只触发一次 webhook。"""
        hook = Webhook(url="https://example.local/hook")
        post_calls: List[int] = []
        lock = threading.Lock()

        def post(url, body, headers, timeout):
            with lock:
                post_calls.append(1)
            return 200, {}

        dispatcher = WebhookDispatcher(hooks=[hook], http_post=post)
        evt = NotificationEvent.from_state_transition(price_item, state=ConfigState.APPLIED)
        assert evt is not None

        threads = [threading.Thread(target=dispatcher.dispatch, args=(evt,)) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # 由于 dedup_set 的线程锁,并发调用只有 1 次真正发请求
        assert len(post_calls) == 1
        assert dispatcher.seen_size() == 1


# ===========================================================================
# 11. 模块导入面 smoke 测试
# ===========================================================================


class TestNotifyModuleExports:
    def test_top_level_imports(self) -> None:
        from his_config_governance import notify
        assert hasattr(notify, "NotifyEventType")
        assert hasattr(notify, "NotificationEvent")
        assert hasattr(notify, "Webhook")
        assert hasattr(notify, "WebhookDispatcher")
        assert hasattr(notify, "DispatchResult")
        assert hasattr(notify, "InProcessNotifier")
        assert hasattr(notify, "build_pipeline_notify_hook")
        assert hasattr(notify, "emit_notification")
        assert hasattr(notify, "register_builtin_subscribers")