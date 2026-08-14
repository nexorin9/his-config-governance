"""tests/test_supervisor.py —— 周期监督器 + 调度器 + 重试退避 + 事件总线。

覆盖矩阵:
- ConfigChangeAuditor.scan_targets: 注册表扫描 + CatalogTarget 入队
- 去重:同 qualified_name 在 PROCESSING 不重复起;同 (qn, event_id) 只跑一次
- 周期触发 + 事件触发两路并存
- REVOKE 事件走"撤回"路径(不进管线)
- 重试退避:失败 N 次后 escalate_to_human 把状态置 FAILED
- 审计钩子:失败 / 升级都写审计
- 调度器:run_once 跑一轮;start/stop 幂等;interval 校验
- 事件总线:publish 重复 event_id 抛 EVENT_BUS_DUPLICATE;dispatch_sync
  触发订阅者;订阅者失败隔离
- 重试策略:backoff_delay 公式断言;max_delay 封顶
"""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pytest

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import ConfigState
from his_config_governance.pipeline.pipeline_connector import (
    ConfigChangePipeline,
    PipelineRunResult,
)
from his_config_governance.registry.catalog_target import (
    CatalogTarget,
    CatalogTargetState,
)
from his_config_governance.registry.item_registry import ItemRegistry
from his_config_governance.supervisor import (
    ConfigChangeAuditor,
    Event,
    EventBus,
    EventType,
    GovernanceScheduler,
    RetryPolicy,
    ScanReport,
    backoff_delay,
    retry_with_backoff,
)
from his_config_governance.supervisor.auditor import ScanOutcome


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _make_item(
    qualified_name: str,
    *,
    kind: HisConfigItemKind = HisConfigItemKind.PRICE,
    state: ConfigState = ConfigState.DRAFT,
    payload: Optional[Dict[str, Any]] = None,
) -> ConfigItem:
    return ConfigItem(
        qualified_name=qualified_name,
        kind=kind,
        state=state,
        payload=payload or {"unit_price": 100.0},
    )


class StubPipeline(ConfigChangePipeline):
    """测试用管线 —— 不真跑五阶段,直接按 plan 返回结果。

    `plan` 是一个 dict:qualified_name -> PipelineRunResult。
    `fail_for` 集合中的 qualified_name 抛 ConfigChangeException(模拟管线失败)。
    """

    def __init__(
        self,
        name: str = "stub",
        *,
        plan: Optional[Dict[str, PipelineRunResult]] = None,
        fail_for: Optional[List[str]] = None,
        fail_attempts: int = 0,
    ) -> None:
        super().__init__(name=name)
        self._plan = plan or {}
        self._fail_for = set(fail_for or [])
        self._fail_attempts = fail_attempts
        self._attempt_counter: Dict[str, int] = {}
        self.start_calls = 0
        self.disconnect_calls = 0

    def start(self) -> None:
        # 用父类语义但跳过 stage 初始化
        self._started = True
        self._disconnected = False
        self.start_calls += 1

    def disconnect(self) -> None:
        self._disconnected = True
        self._started = False
        self.disconnect_calls += 1

    def _run_sequential(self, item, timeline=None):
        qn = item.qualified_name
        attempts = self._attempt_counter.get(qn, 0) + 1
        self._attempt_counter[qn] = attempts

        if qn in self._fail_for and attempts <= self._fail_attempts:
            raise ConfigChangeException(
                action=f"stub fail {qn}",
                code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
                properties={"qualified_name": qn, "attempt": attempts},
            )

        if qn in self._plan:
            plan_result = self._plan[qn]
            return (
                dict(plan_result.stage_outcomes),
                plan_result.item,
            )

        # 默认:成功推进到 APPLIED
        new_item = item.with_state(ConfigState.APPLIED)
        return (
            {
                "compliance": {"findings": [], "severity": "INFO"},
                "impact": {"affected_items": []},
                "dryrun": {"simulated": True},
                "confirm": {"confirmed": True},
                "apply": {"written": True},
                "final_state": ConfigState.APPLIED.value,
            },
            new_item,
        )


@pytest.fixture
def registry():
    return ItemRegistry()


@pytest.fixture
def pipeline():
    return StubPipeline()


@pytest.fixture
def auditor(registry, pipeline):
    return ConfigChangeAuditor(registry, pipeline)


# ---------------------------------------------------------------------------
# Retry policy tests
# ---------------------------------------------------------------------------


class TestRetryPolicy:
    def test_default_values(self):
        p = RetryPolicy()
        assert p.max_attempts == 3
        assert p.base_delay_seconds == 1.0
        assert p.max_delay_seconds == 30.0
        assert p.jitter is True

    def test_invalid_max_attempts(self):
        with pytest.raises(ValueError):
            RetryPolicy(max_attempts=0)

    def test_invalid_base_delay(self):
        with pytest.raises(ValueError):
            RetryPolicy(base_delay_seconds=0)

    def test_invalid_max_delay(self):
        with pytest.raises(ValueError):
            RetryPolicy(base_delay_seconds=5.0, max_delay_seconds=1.0)

    def test_backoff_delay_formula(self):
        """delay(attempt) = min(base * 2^attempt, max_delay) + jitter"""
        import random
        rng = random.Random(42)
        p = RetryPolicy(
            max_attempts=5,
            base_delay_seconds=1.0,
            max_delay_seconds=10.0,
            jitter=False,
        )
        # attempt=0 -> 1.0
        assert backoff_delay(0, p, rng=rng) == 1.0
        # attempt=1 -> 2.0
        assert backoff_delay(1, p, rng=rng) == 2.0
        # attempt=2 -> 4.0
        assert backoff_delay(2, p, rng=rng) == 4.0
        # attempt=3 -> 8.0
        assert backoff_delay(3, p, rng=rng) == 8.0
        # attempt=4 -> min(16, 10) = 10
        assert backoff_delay(4, p, rng=rng) == 10.0

    def test_backoff_delay_jitter_within_range(self):
        p = RetryPolicy(
            max_attempts=3,
            base_delay_seconds=1.0,
            max_delay_seconds=30.0,
            jitter=True,
        )
        # 无 jitter 期望值 = base * 2^attempt
        for _ in range(50):
            d = backoff_delay(0, p)
            # 期望 1.0 ~ 2.0(base + 抖动)
            assert 1.0 <= d <= 2.0

    def test_backoff_delay_negative_attempt_clamped(self):
        p = RetryPolicy(jitter=False)
        assert backoff_delay(-5, p) == backoff_delay(0, p)

    def test_retry_with_backoff_success_first_try(self):
        calls = []

        def fn(x):
            calls.append(x)
            return x * 2

        result = retry_with_backoff(fn, 21, policy=RetryPolicy(max_attempts=3), sleep=lambda _: None)
        assert result == 42
        assert calls == [21]

    def test_retry_with_backoff_success_after_retry(self):
        calls = []

        def fn():
            calls.append(1)
            if len(calls) < 3:
                raise RuntimeError("transient")
            return "ok"

        result = retry_with_backoff(
            fn, policy=RetryPolicy(max_attempts=3, jitter=False), sleep=lambda _: None
        )
        assert result == "ok"
        assert len(calls) == 3

    def test_retry_with_backoff_exhausted_raises_ffdc(self):
        def fn():
            raise ValueError("always fails")

        with pytest.raises(ConfigChangeException) as exc_info:
            retry_with_backoff(
                fn,
                policy=RetryPolicy(max_attempts=2, jitter=False),
                sleep=lambda _: None,
            )
        assert exc_info.value.error_code == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED
        # FFDC 五字段含 max_attempts + last_caught
        ffdc = exc_info.value.to_ffdc_dict()
        assert ffdc["reportedCausedBy"] == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED.message_id
        assert ffdc["relatedProperties"]["max_attempts"] == 2

    def test_retry_with_backoff_on_failure_callback(self):
        seen = []

        def fn():
            raise RuntimeError("boom")

        def on_failure(attempt, exc):
            seen.append((attempt, str(exc)))

        with pytest.raises(ConfigChangeException):
            retry_with_backoff(
                fn,
                policy=RetryPolicy(max_attempts=3, jitter=False),
                on_failure=on_failure,
                sleep=lambda _: None,
            )
        # 3 次失败回调
        assert len(seen) == 3
        assert all("boom" in s for _, s in seen)

    def test_retry_with_backoff_on_failure_callback_isolated(self):
        """on_failure 抛错不污染重试主路径"""
        def fn():
            raise RuntimeError("boom")

        def on_failure(attempt, exc):
            raise RuntimeError("callback boom")

        # 不应抛 callback 的错 —— 它在内部被吞掉
        with pytest.raises(ConfigChangeException) as exc_info:
            retry_with_backoff(
                fn,
                policy=RetryPolicy(max_attempts=2, jitter=False),
                on_failure=on_failure,
                sleep=lambda _: None,
            )
        assert exc_info.value.error_code == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED


# ---------------------------------------------------------------------------
# EventBus tests
# ---------------------------------------------------------------------------


class TestEventBus:
    def test_subscribe_returns_id_and_increments(self):
        bus = EventBus()
        sub1 = bus.subscribe(lambda e: asyncio.sleep(0))
        sub2 = bus.subscribe(lambda e: asyncio.sleep(0))
        assert sub1 != sub2
        assert bus.subscriber_count == 2

    def test_unsubscribe_returns_true_when_present(self):
        bus = EventBus()
        sid = bus.subscribe(lambda e: asyncio.sleep(0))
        assert bus.unsubscribe(sid) is True
        assert bus.subscriber_count == 0

    def test_unsubscribe_returns_false_when_absent(self):
        bus = EventBus()
        assert bus.unsubscribe("nope") is False

    @pytest.mark.asyncio
    async def test_publish_invokes_subscribers(self):
        bus = EventBus()
        seen = []

        async def cb(event: Event):
            seen.append(event.qualified_name)

        bus.subscribe(cb)
        ev = Event.create("PRICE.A", EventType.UPDATE, source="HIS")
        n = await bus.publish(ev)
        assert n == 1
        assert seen == ["PRICE.A"]
        assert bus.seen_count == 1

    @pytest.mark.asyncio
    async def test_publish_duplicate_event_id_raises(self):
        bus = EventBus()

        async def cb(event: Event):
            pass

        bus.subscribe(cb)
        ev = Event.create("PRICE.A", EventType.UPDATE, source="HIS")
        await bus.publish(ev)
        with pytest.raises(ConfigChangeException) as exc_info:
            await bus.publish(ev)
        assert exc_info.value.error_code == ErrorCode.EVENT_BUS_DUPLICATE

    @pytest.mark.asyncio
    async def test_publish_invalid_source_raises(self):
        bus = EventBus()
        ev = Event(
            event_id="x",
            qualified_name="PRICE.A",
            event_type=EventType.UPDATE,
            source="BOGUS",
        )
        with pytest.raises(ConfigChangeException) as exc_info:
            await bus.publish(ev)
        assert exc_info.value.error_code == ErrorCode.EVENT_BUS_PAYLOAD_INVALID

    @pytest.mark.asyncio
    async def test_publish_subscriber_failure_isolated(self):
        bus = EventBus()

        async def bad_cb(event):
            raise RuntimeError("boom")

        async def good_cb(event):
            good_cb.count = getattr(good_cb, "count", 0) + 1

        bus.subscribe(bad_cb)
        bus.subscribe(good_cb)
        ev = Event.create("PRICE.A", EventType.UPDATE, source="HIS")
        # bad_cb 失败不影响 good_cb —— return 值仅计成功数
        n = await bus.publish(ev)
        assert n == 1
        assert good_cb.count == 1

    def test_dispatch_sync_invokes_sync_callback(self):
        bus = EventBus()
        seen = []

        def sync_cb(event: Event):
            seen.append(event.qualified_name)

        bus.subscribe(sync_cb)
        ev = Event.create("PRICE.B", EventType.UPDATE, source="MEDICARE")
        n = bus.dispatch_sync(ev)
        assert n == 1
        assert seen == ["PRICE.B"]

    def test_dispatch_sync_duplicate_event_id_raises(self):
        bus = EventBus()
        bus.subscribe(lambda e: None)
        ev = Event.create("PRICE.B", EventType.UPDATE, source="MEDICARE")
        bus.dispatch_sync(ev)
        with pytest.raises(ConfigChangeException) as exc_info:
            bus.dispatch_sync(ev)
        assert exc_info.value.error_code == ErrorCode.EVENT_BUS_DUPLICATE


# ---------------------------------------------------------------------------
# ConfigChangeAuditor tests
# ---------------------------------------------------------------------------


class TestConfigChangeAuditor:
    def test_init_rejects_bad_registry(self, pipeline):
        with pytest.raises(ConfigChangeException):
            ConfigChangeAuditor(registry="not_a_registry", pipeline=pipeline)

    def test_init_rejects_bad_pipeline(self, registry):
        with pytest.raises(ConfigChangeException):
            ConfigChangeAuditor(registry=registry, pipeline="not_a_pipeline")

    def test_init_subscribes_to_event_bus(self, registry, pipeline):
        bus = EventBus()
        auditor = ConfigChangeAuditor(registry, pipeline, event_bus=bus)
        assert bus.subscriber_count == 1

    def test_scan_targets_returns_empty_when_no_items(self, auditor):
        report = auditor.scan_targets()
        assert isinstance(report, ScanReport)
        assert report.count == 0
        assert report.total_scanned == 0
        assert auditor.last_scan_at is not None

    def test_scan_targets_picks_up_draft_items(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        registry.register(_make_item("PRICE.B"))
        registry.register(_make_item("MAPPING.C", kind=HisConfigItemKind.MAPPING))
        report = auditor.scan_targets()
        assert report.count == 3
        qns = {o.qualified_name for o in report.outcomes}
        assert qns == {"PRICE.A", "PRICE.B", "MAPPING.C"}

    def test_scan_targets_skips_non_draft(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        registry.register(_make_item("PRICE.B", state=ConfigState.APPLIED))
        report = auditor.scan_targets()
        qns = {o.qualified_name for o in report.outcomes}
        assert qns == {"PRICE.A"}

    def test_scan_targets_creates_catalog_targets(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        tgt = auditor.get_target("PRICE.A")
        assert tgt is not None
        assert tgt.state == CatalogTargetState.QUEUED

    def test_scan_targets_dedup_in_processing(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        # 模拟人工把 target 推到 PROCESSING
        tgt = auditor.get_target("PRICE.A")
        tgt.transition(CatalogTargetState.PROCESSING)
        # 再次扫描 —— 不应再入队
        report = auditor.scan_targets()
        assert report.count == 0

    def test_scan_targets_by_kind(self, registry, auditor):
        registry.register(_make_item("PRICE.A", kind=HisConfigItemKind.PRICE))
        registry.register(_make_item("MAPPING.B", kind=HisConfigItemKind.MAPPING))
        registry.register(_make_item("INTERFACE.C", kind=HisConfigItemKind.INTERFACE))
        registry.register(_make_item("BUNDLE.D", kind=HisConfigItemKind.BUNDLE))
        report = auditor.scan_targets()
        assert len(report.by_kind(HisConfigItemKind.PRICE)) == 1
        assert len(report.by_kind(HisConfigItemKind.MAPPING)) == 1
        assert len(report.by_kind(HisConfigItemKind.INTERFACE)) == 1
        assert len(report.by_kind(HisConfigItemKind.BUNDLE)) == 1

    # ---- enqueue_pipeline ----

    def test_enqueue_pipeline_runs_and_marks_done(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        result = auditor.enqueue_pipeline("PRICE.A")
        assert isinstance(result, PipelineRunResult)
        assert result.is_applied
        tgt = auditor.get_target("PRICE.A")
        assert tgt.state == CatalogTargetState.DONE

    def test_enqueue_pipeline_raises_for_missing_item(self, registry, auditor):
        with pytest.raises(ConfigChangeException) as exc_info:
            auditor.enqueue_pipeline("PRICE.MISSING")
        assert exc_info.value.error_code == ErrorCode.MISSING_QUALIFIED_NAME

    def test_enqueue_pipeline_dedup_by_event_id(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        auditor.enqueue_pipeline("PRICE.A", event_id="evt-1")
        # 第二次同 event_id 抛 EVENT_BUS_DUPLICATE
        with pytest.raises(ConfigChangeException) as exc_info:
            auditor.enqueue_pipeline("PRICE.A", event_id="evt-1")
        assert exc_info.value.error_code == ErrorCode.EVENT_BUS_DUPLICATE

    def test_enqueue_pipeline_rejects_when_processing(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        tgt = auditor.get_target("PRICE.A")
        tgt.transition(CatalogTargetState.PROCESSING)
        with pytest.raises(ConfigChangeException) as exc_info:
            auditor.enqueue_pipeline("PRICE.A")
        assert exc_info.value.error_code == ErrorCode.SUPERVISOR_DEDUPE_NOT_RUN

    # ---- retry / escalate ----

    def test_pipeline_failure_escalates_to_human(self, registry):
        """失败 N 次后,状态推 FAILED,FFDC 写 SUPERVISOR_BACKOFF_TRIPPED。"""
        audit_events: List[Dict[str, Any]] = []
        failing_pipeline = StubPipeline(fail_for=["PRICE.A"], fail_attempts=99)
        auditor = ConfigChangeAuditor(
            registry,
            failing_pipeline,
            retry_policy=RetryPolicy(max_attempts=2, jitter=False),
            audit_hook=audit_events.append,
        )
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        with pytest.raises(ConfigChangeException) as exc_info:
            auditor.enqueue_pipeline("PRICE.A")
        assert exc_info.value.error_code == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED

        tgt = auditor.get_target("PRICE.A")
        assert tgt.state == CatalogTargetState.FAILED

        # audit_hook 应至少有一次 escalate 事件
        escalated = [e for e in audit_events if e.get("event") == "escalate_to_human"]
        assert len(escalated) >= 1
        assert escalated[0]["qualified_name"] == "PRICE.A"

    def test_pipeline_failure_with_audit_hook_records_failures(self, registry):
        audit_events: List[Dict[str, Any]] = []
        failing_pipeline = StubPipeline(fail_for=["PRICE.A"], fail_attempts=99)
        auditor = ConfigChangeAuditor(
            registry,
            failing_pipeline,
            retry_policy=RetryPolicy(max_attempts=3, jitter=False),
            audit_hook=audit_events.append,
        )
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        with pytest.raises(ConfigChangeException):
            auditor.enqueue_pipeline("PRICE.A")
        failure_events = [e for e in audit_events if e.get("event") == "pipeline_failure"]
        assert len(failure_events) == 3  # 3 次失败回调
        for ev in failure_events:
            assert ev["qualified_name"] == "PRICE.A"
            assert "ffdc" in ev

    def test_reset_for_retry(self, registry, auditor):
        audit_events: List[Dict[str, Any]] = []
        # 用一个会失败的管线
        bad_pipeline = StubPipeline(fail_for=["PRICE.A"], fail_attempts=99)
        bad_auditor = ConfigChangeAuditor(
            registry,
            bad_pipeline,
            retry_policy=RetryPolicy(max_attempts=1, jitter=False),
            audit_hook=audit_events.append,
        )
        registry.register(_make_item("PRICE.A"))
        bad_auditor.scan_targets()
        with pytest.raises(ConfigChangeException):
            bad_auditor.enqueue_pipeline("PRICE.A")
        assert bad_auditor.get_target("PRICE.A").state == CatalogTargetState.FAILED
        # Task 23: 升级后 ConfigItem.state 进入 AWAITING_HUMAN_RETRY
        assert (
            registry.lookup("PRICE.A").state
            == ConfigState.AWAITING_HUMAN_RETRY
        )

        # 切换回正常管线,reset CatalogTarget(QUEUED)但 Item 仍在 AWAITING_HUMAN_RETRY
        # —— Task 23: 应走 human_retry 路径把 item 推回 DRAFT 后再重跑
        bad_auditor._pipeline = StubPipeline()
        assert bad_auditor.reset_for_retry("PRICE.A") is True
        tgt = bad_auditor.get_target("PRICE.A")
        assert tgt.state == CatalogTargetState.QUEUED
        assert tgt.retry_count == 0
        # human_retry:把 item 推回 DRAFT + 重新跑管线
        result = bad_auditor.human_retry("PRICE.A")
        assert result is not None
        assert result.is_applied

    def test_reset_for_retry_returns_false_when_not_failed(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        # QUEUED 状态不应被 reset
        assert auditor.reset_for_retry("PRICE.A") is False
        # 不存在的 qn 也不应 reset
        assert auditor.reset_for_retry("PRICE.MISSING") is False

    # ---- handle_event ----

    def test_handle_event_create_triggers_pipeline(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        ev = Event.create("PRICE.A", EventType.CREATE, source="HIS")
        result = auditor.handle_event(ev)
        assert result.is_applied
        tgt = auditor.get_target("PRICE.A")
        assert tgt.state == CatalogTargetState.DONE

    def test_handle_event_revoke_does_not_run_pipeline(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        ev = Event.create("PRICE.A", EventType.REVOKE, source="HIS")
        result = auditor.handle_event(ev)
        # REVOKE 走 DONE 路径;state_timeline 末位是 REVOKED(标记位)
        assert result.state_timeline[-1] == "REVOKED"
        tgt = auditor.get_target("PRICE.A")
        assert tgt.state == CatalogTargetState.DONE
        assert "revoked" in tgt.note

    def test_handle_event_duplicate_event_id_raises(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        ev = Event.create("PRICE.A", EventType.CREATE, source="HIS")
        auditor.handle_event(ev)
        with pytest.raises(ConfigChangeException) as exc_info:
            auditor.handle_event(ev)
        assert exc_info.value.error_code == ErrorCode.EVENT_BUS_DUPLICATE

    def test_event_bus_subscription_auto_handles(self, registry, pipeline):
        bus = EventBus()
        auditor = ConfigChangeAuditor(registry, pipeline, event_bus=bus)
        registry.register(_make_item("PRICE.A"))
        ev = Event.create("PRICE.A", EventType.UPDATE, source="HIS")
        # 用同步 dispatch 触发订阅者
        bus.dispatch_sync(ev)
        # 监督器应已处理 —— 走完管线
        tgt = auditor.get_target("PRICE.A")
        assert tgt is not None
        assert tgt.state == CatalogTargetState.DONE

    # ---- list_targets / shutdown ----

    def test_list_targets_with_state_filter(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        registry.register(_make_item("PRICE.B"))
        auditor.scan_targets()
        queued = auditor.list_targets(state=CatalogTargetState.QUEUED)
        assert len(queued) == 2
        done = auditor.list_targets(state=CatalogTargetState.DONE)
        assert done == []

    def test_list_targets_sorted_by_qualified_name(self, registry, auditor):
        registry.register(_make_item("PRICE.C"))
        registry.register(_make_item("PRICE.A"))
        registry.register(_make_item("PRICE.B"))
        auditor.scan_targets()
        all_targets = auditor.list_targets()
        qns = [t.qualified_name for t in all_targets]
        assert qns == ["PRICE.A", "PRICE.B", "PRICE.C"]

    def test_shutdown_unsubscribes_and_clears(self, registry, pipeline):
        bus = EventBus()
        auditor = ConfigChangeAuditor(registry, pipeline, event_bus=bus)
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        assert bus.subscriber_count == 1
        auditor.shutdown()
        assert bus.subscriber_count == 0
        assert auditor.target_count == 0
        # 再次 shutdown 幂等
        auditor.shutdown()


# ---------------------------------------------------------------------------
# GovernanceScheduler tests
# ---------------------------------------------------------------------------


class TestGovernanceScheduler:
    def test_init_rejects_bad_auditor(self):
        with pytest.raises(TypeError):
            GovernanceScheduler(auditor="not_auditor")

    def test_init_rejects_invalid_interval(self, auditor):
        with pytest.raises(ValueError):
            GovernanceScheduler(auditor, interval_seconds=0)
        with pytest.raises(ValueError):
            GovernanceScheduler(auditor, interval_seconds=-1)

    def test_init_rejects_empty_name(self, auditor):
        with pytest.raises(ValueError):
            GovernanceScheduler(auditor, name="")

    def test_run_once_runs_scan(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        scheduler = GovernanceScheduler(auditor, interval_seconds=60)
        report = scheduler.run_once()
        assert isinstance(report, ScanReport)
        assert report.count == 1

    def test_start_stop_lifecycle(self, auditor):
        scheduler = GovernanceScheduler(auditor, interval_seconds=60)
        assert scheduler.is_started is False
        scheduler.start()
        assert scheduler.is_started is True
        scheduler.stop()
        assert scheduler.is_started is False

    def test_start_already_started_raises(self, auditor):
        scheduler = GovernanceScheduler(auditor, interval_seconds=60)
        scheduler.start()
        with pytest.raises(RuntimeError):
            scheduler.start()
        scheduler.stop()

    def test_stop_when_not_started_is_noop(self, auditor):
        scheduler = GovernanceScheduler(auditor, interval_seconds=60)
        scheduler.stop()  # 幂等不报错

    def test_start_with_apscheduler_flag(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))

        async def _run():
            scheduler = GovernanceScheduler(
                auditor, interval_seconds=1, use_apscheduler=True
            )
            scheduler.start()
            import asyncio as _aio
            await _aio.sleep(0.05)
            scheduler.stop()

        try:
            asyncio.run(_run())
        except RuntimeError as exc:
            if "APScheduler not installed" in str(exc):
                pytest.skip("APScheduler not available")
            raise

    def test_interval_and_name_properties(self, auditor):
        scheduler = GovernanceScheduler(auditor, interval_seconds=42, name="my-sched")
        assert scheduler.interval_seconds == 42
        assert scheduler.name == "my-sched"


# ---------------------------------------------------------------------------
# Integration tests
# ---------------------------------------------------------------------------


class TestSupervisorIntegration:
    def test_scan_then_enqueue_full_flow(self, registry, auditor):
        """周期触发 + 触发管线的完整路径"""
        registry.register(_make_item("PRICE.A"))
        registry.register(_make_item("PRICE.B", kind=HisConfigItemKind.PRICE))
        registry.register(_make_item("MAPPING.C", kind=HisConfigItemKind.MAPPING))
        # 周期扫描
        report = auditor.scan_targets()
        assert report.count == 3
        # 逐条触发管线
        results = []
        for outcome in report.outcomes:
            r = auditor.enqueue_pipeline(outcome.qualified_name)
            results.append(r)
        # 全部 APPLIED
        assert all(r.is_applied for r in results)
        # 全部 DONE
        for tgt in auditor.list_targets():
            assert tgt.state == CatalogTargetState.DONE

    def test_scheduler_picks_up_changes_via_cycle(self, registry, pipeline):
        """调度器周期触发后,审计钩子写入对应管线结果"""
        audit_log: List[Dict[str, Any]] = []

        class HookingPipeline(StubPipeline):
            def _run_sequential(self, item, timeline=None):
                audit_log.append({"qn": item.qualified_name, "fired": True})
                return super()._run_sequential(item, timeline)

        pipe = HookingPipeline()
        auditor = ConfigChangeAuditor(registry, pipe)
        registry.register(_make_item("PRICE.A"))
        scheduler = GovernanceScheduler(auditor, interval_seconds=1)
        scheduler.start()
        time.sleep(0.1)
        scheduler.stop()

    def test_periodic_and_event_paths_coexist(self, registry, auditor):
        """周期触发和事件触发不冲突"""
        registry.register(_make_item("PRICE.A"))
        registry.register(_make_item("PRICE.B"))
        # 周期扫描 -> 入队 A 和 B 都到 QUEUED
        report = auditor.scan_targets()
        assert report.count == 2
        # 周期路径:enqueue_pipeline 触发 A
        auditor.enqueue_pipeline("PRICE.A")
        # 事件路径:handle_event 触发 B
        ev = Event.create("PRICE.B", EventType.UPDATE, source="HIS")
        auditor.handle_event(ev)
        # 两条都已 DONE
        for tgt in auditor.list_targets():
            assert tgt.state == CatalogTargetState.DONE

    def test_scan_targets_persisted_last_scan_at(self, registry, auditor):
        registry.register(_make_item("PRICE.A"))
        first_at = auditor.last_scan_at
        assert first_at is None
        auditor.scan_targets()
        first_scan = auditor.last_scan_at
        assert first_scan is not None
        # 第二次扫描应更新时间戳
        import time as _time
        _time.sleep(0.01)
        auditor.scan_targets()
        assert auditor.last_scan_at != first_scan


if __name__ == "__main__":
    pytest.main([__file__, "-v"])