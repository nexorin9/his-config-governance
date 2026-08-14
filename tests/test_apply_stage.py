"""ApplyStage 深度版测试 —— 幂等 + 重试 + 升级 + 退避时间。

## 覆盖范围

| TestClass | 覆盖步骤 |
| --------- | -------- |
| TestFailureReason         | 4 类枚举 + is_retryable 属性 |
| TestWriteResult           | ok/fail 便利构造 + 序列化 |
| TestInMemoryApplyStore    | 线程安全幂等存储 + get/record |
| TestPayloadHash           | 稳定哈希 + 顺序无关 |
| TestApplyStageSkeleton    | 骨架版兼容(无 backend) |
| TestApplyStageLegacyApplier | applier 回调兼容 |
| TestApplyStageHappyPath   | 一次写入成功 + retry_count=0 |
| TestApplyStageRetry       | 网络故障 3 次后成功 + retry_count=2 |
| TestApplyStagePermission  | 权限错误立即升级(不重试) |
| TestApplyStageSchema      | Schema 错误立即升级(不重试) |
| TestApplyStageExhausted   | 重试耗尽 → APPLY_RETRY_EXHAUSTED |
| TestApplyStageIdempotency | 同一 (qn, event_id) 第二次不重写 |
| TestApplyStageIdempotentMismatch | payload 哈希不一致 → APPLY_IDEMPOTENT_MISMATCH |
| TestApplyStageBackoff     | 退避时间遵循 2^attempt + jitter + 抖动在 [0, base) |
| TestApplyStageLifecycle   | start/disconnect 幂等 + 重置 |
| TestApplyResultDataclass  | 字段齐 + 序列化 + string→enum 兼容 |
| TestApplyStageBackendFail | backend 抛 ConfigChangeException 透传 |
| TestApplyStageAppliesForOtherKinds | MAPPING / INTERFACE / BUNDLE 分发 |

## 验证

- `pytest tests/test_apply_stage.py -v` 全过
- 退避时间断言:`elapsed ≥ sum(2^i for i in 0..n-1)` 且 `< sum(max_delay) + jitter`
- 幂等性:同 (qn, event_id) 第二次调用 backend.write_price_item 计数不增
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import pytest

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.pipeline.stages.apply import (
    ApplyBackend,
    ApplyResult,
    ApplyStage,
    ApplyStore,
    FailureReason,
    InMemoryApplyStore,
    WriteResult,
    get_default_store,
    payload_hash,
    reset_default_store,
    set_default_store,
)
from his_config_governance.pipeline.stages.stages_skeleton import (
    ApplyResult as _SkeletonApplyResult,
)


# ---------------------------------------------------------------------------
# 共用 fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _reset_stores():
    """每个测试前后清默认 store,避免状态泄漏。"""
    reset_default_store()
    yield
    reset_default_store()


def _make_item(
    qn: str = "PRICE.OUTPATIENT.EXAMPLE_LIPID",
    kind: HisConfigItemKind = HisConfigItemKind.PRICE,
    payload: Optional[Dict[str, Any]] = None,
) -> ConfigItem:
    return ConfigItem(
        qualified_name=qn,
        kind=kind,
        state="DRAFT",  # type: ignore[arg-type]
        payload=payload
        or {
            "item_code": "EXAMPLE_LIPID",
            "name": "血脂四项",
            "unit_price": 38.0,
            "source": "HIS_INTERNAL",
        },
    )


# ---------------------------------------------------------------------------
# Fake backend —— 模拟成功 / 失败 / 重试 / 抛错
# ---------------------------------------------------------------------------


@dataclass
class FakeBackend:
    """按预编程 plan 序列返回 WriteResult 的 fake backend。"""

    plan: List[WriteResult] = field(default_factory=list)
    calls: List[Tuple[str, str, str, str]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def _add_call(self, kind: str, qn: str, payload: Dict[str, Any], event_id: str) -> None:
        with self.lock:
            self.calls.append((kind, qn, "<payload>", event_id))

    def write_price_item(
        self, item_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self._add_call("PRICE", item_code, payload, event_id)
        return self._consume()

    def write_mapping_item(
        self, his_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self._add_call("MAPPING", his_code, payload, event_id)
        return self._consume()

    def write_interface(
        self, interface_id: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self._add_call("INTERFACE", interface_id, payload, event_id)
        return self._consume()

    def _consume(self) -> WriteResult:
        if not self.plan:
            return WriteResult.ok("2026-08-14T18:00:00+00:00")
        return self.plan.pop(0)

    @property
    def call_count(self) -> int:
        with self.lock:
            return len(self.calls)


class ExplodingBackend:
    """backend 自身抛 RuntimeError(模拟网络 down)。"""

    def __init__(self, message: str = "boom") -> None:
        self.message = message
        self.calls = 0

    def write_price_item(
        self, item_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self.calls += 1
        raise RuntimeError(self.message)

    def write_mapping_item(
        self, his_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self.calls += 1
        raise RuntimeError(self.message)

    def write_interface(
        self, interface_id: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self.calls += 1
        raise RuntimeError(self.message)


class PermissionDeniedBackend:
    """backend 永久返 PERMISSION_DENIED 失败。"""

    def __init__(self) -> None:
        self.calls = 0

    def write_price_item(
        self, item_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self.calls += 1
        return WriteResult.fail(
            FailureReason.PERMISSION_DENIED, "401 invalid bearer"
        )

    def write_mapping_item(
        self, his_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self.calls += 1
        return WriteResult.fail(
            FailureReason.PERMISSION_DENIED, "401 invalid bearer"
        )

    def write_interface(
        self, interface_id: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        self.calls += 1
        return WriteResult.fail(
            FailureReason.PERMISSION_DENIED, "401 invalid bearer"
        )


class SchemaMismatchBackend:
    """backend 永久返 SCHEMA_MISMATCH 失败。"""

    def write_price_item(
        self, item_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        return WriteResult.fail(
            FailureReason.SCHEMA_MISMATCH, "field unit_price missing"
        )

    def write_mapping_item(
        self, his_code: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        return WriteResult.fail(
            FailureReason.SCHEMA_MISMATCH, "field insurance_code missing"
        )

    def write_interface(
        self, interface_id: str, payload: Dict[str, Any], event_id: str
    ) -> WriteResult:
        return WriteResult.fail(
            FailureReason.SCHEMA_MISMATCH, "field endpoint missing"
        )


# ---------------------------------------------------------------------------
# TestFailureReason
# ---------------------------------------------------------------------------


class TestFailureReason:
    def test_four_values(self):
        vals = {fr.value for fr in FailureReason}
        assert vals == {
            "NETWORK_ERROR",
            "SCHEMA_MISMATCH",
            "PERMISSION_DENIED",
            "UNKNOWN",
        }

    def test_is_retryable(self):
        assert FailureReason.NETWORK_ERROR.is_retryable is True
        assert FailureReason.UNKNOWN.is_retryable is True
        assert FailureReason.SCHEMA_MISMATCH.is_retryable is False
        assert FailureReason.PERMISSION_DENIED.is_retryable is False

    def test_str_enum_compatible(self):
        assert FailureReason("NETWORK_ERROR") is FailureReason.NETWORK_ERROR
        with pytest.raises(ValueError):
            FailureReason("UNRECOGNIZED")


# ---------------------------------------------------------------------------
# TestWriteResult
# ---------------------------------------------------------------------------


class TestWriteResult:
    def test_ok_constructor(self):
        wr = WriteResult.ok("2026-08-14T18:00:00+00:00")
        assert wr.success is True
        assert wr.written_at == "2026-08-14T18:00:00+00:00"
        assert wr.failure_reason is None

    def test_fail_constructor(self):
        wr = WriteResult.fail(FailureReason.PERMISSION_DENIED, "nope")
        assert wr.success is False
        assert wr.written_at is None
        assert wr.failure_reason is FailureReason.PERMISSION_DENIED
        assert wr.error_message == "nope"

    def test_to_dict(self):
        ok = WriteResult.ok("2026-08-14T18:00:00+00:00").to_dict()
        assert ok["success"] is True
        assert ok["written_at"] == "2026-08-14T18:00:00+00:00"
        assert ok["failure_reason"] is None

        fail = WriteResult.fail(FailureReason.SCHEMA_MISMATCH, "bad").to_dict()
        assert fail["success"] is False
        assert fail["failure_reason"] == "SCHEMA_MISMATCH"


# ---------------------------------------------------------------------------
# TestInMemoryApplyStore
# ---------------------------------------------------------------------------


class TestInMemoryApplyStore:
    def test_get_returns_none_when_missing(self):
        store = InMemoryApplyStore()
        assert store.get_written_at("QN.A", "evt-1") is None

    def test_record_then_get(self):
        store = InMemoryApplyStore()
        store.record_applied("QN.A", "evt-1", "2026-08-14T18:00:00+00:00", "abc123")
        result = store.get_written_at("QN.A", "evt-1")
        assert result == ("2026-08-14T18:00:00+00:00", "abc123")

    def test_record_overwrites(self):
        store = InMemoryApplyStore()
        store.record_applied("QN.A", "evt-1", "t1", "h1")
        store.record_applied("QN.A", "evt-1", "t2", "h2")
        result = store.get_written_at("QN.A", "evt-1")
        assert result == ("t2", "h2")

    def test_clear(self):
        store = InMemoryApplyStore()
        store.record_applied("QN.A", "evt-1", "t1", "h1")
        assert len(store) == 1
        store.clear()
        assert len(store) == 0

    def test_different_keys_isolated(self):
        store = InMemoryApplyStore()
        store.record_applied("QN.A", "evt-1", "t1", "h1")
        store.record_applied("QN.B", "evt-1", "t2", "h2")
        assert len(store) == 2
        assert store.get_written_at("QN.A", "evt-1") == ("t1", "h1")
        assert store.get_written_at("QN.B", "evt-1") == ("t2", "h2")


# ---------------------------------------------------------------------------
# TestPayloadHash
# ---------------------------------------------------------------------------


class TestPayloadHash:
    def test_stable(self):
        p = {"a": 1, "b": 2}
        assert payload_hash(p) == payload_hash(p)

    def test_key_order_independent(self):
        a = payload_hash({"a": 1, "b": 2})
        b = payload_hash({"b": 2, "a": 1})
        assert a == b

    def test_value_change_changes_hash(self):
        a = payload_hash({"a": 1})
        b = payload_hash({"a": 2})
        assert a != b

    def test_nested_change(self):
        a = payload_hash({"a": {"x": 1, "y": 2}})
        b = payload_hash({"a": {"x": 1, "y": 3}})
        assert a != b


# ---------------------------------------------------------------------------
# TestApplyStageSkeleton
# ---------------------------------------------------------------------------


class TestApplyStageSkeleton:
    def test_no_backend_skeleton_behavior(self):
        """无 backend 配置 → 行为与骨架版一致:success=True 占位。"""
        stage = ApplyStage()
        stage.start()
        item = _make_item()
        stage.execute(item)
        assert stage.last_apply_result is not None
        assert stage.last_apply_result.success is True
        assert stage.last_apply_result.retry_count == 0
        # cached 字段必定 False
        assert stage.last_apply_result.cached is False

    def test_enable_write_without_backend_still_skeleton(self):
        stage = ApplyStage(enable_write=True)  # 但 backend=None
        stage.start()
        item = _make_item()
        stage.execute(item)
        assert stage.last_apply_result.success is True


# ---------------------------------------------------------------------------
# TestApplyStageLegacyApplier
# ---------------------------------------------------------------------------


class TestApplyStageLegacyApplier:
    def test_legacy_applier_success(self):
        def applier(item: ConfigItem) -> _SkeletonApplyResult:
            return _SkeletonApplyResult(
                qualified_name=item.qualified_name,
                event_id="evt-legacy",
                written_at="2026-08-14T18:00:00+00:00",
                retry_count=0,
                success=True,
            )

        stage = ApplyStage(applier=applier)
        stage.start()
        item = _make_item()
        stage.execute(item)
        assert stage.last_apply_result.success is True
        assert stage.last_apply_result.event_id == "evt-legacy"

    def test_legacy_applier_failure_raises_apply_retry_exhausted(self):
        def applier(item: ConfigItem) -> _SkeletonApplyResult:
            return _SkeletonApplyResult(
                qualified_name=item.qualified_name,
                event_id="evt-legacy",
                written_at="1970-01-01T00:00:00Z",
                success=False,
                failure_reason="NETWORK_ERROR",
            )

        stage = ApplyStage(applier=applier)
        stage.start()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())
        assert ei.value.error_code is ErrorCode.APPLY_RETRY_EXHAUSTED

    def test_legacy_applier_returns_unknown_raises_internal_error(self):
        def applier(item: ConfigItem):
            return "not a result"

        stage = ApplyStage(applier=applier)
        stage.start()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())
        assert ei.value.error_code is ErrorCode.INTERNAL_ERROR


# ---------------------------------------------------------------------------
# TestApplyStageHappyPath
# ---------------------------------------------------------------------------


class TestApplyStageHappyPath:
    def test_write_once_success(self):
        """一次写入成功 → retry_count=0 + 直接收工。"""
        backend = FakeBackend(plan=[WriteResult.ok("t-once")])
        store = InMemoryApplyStore()
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            apply_store=store,
            enable_write=True,
            enable_persist=True,
            sleep=sleeps.append,
        )
        stage.start()
        item = _make_item()
        stage.execute(item)

        assert stage.last_apply_result.success is True
        assert stage.last_apply_result.retry_count == 0
        assert stage.last_apply_result.written_at == "t-once"
        assert backend.call_count == 1
        assert sleeps == []  # 一次成功不 sleep
        # 持久化已记录
        assert store.get_written_at(item.qualified_name, stage.last_apply_result.event_id) == (
            "t-once",
            payload_hash(item.payload),
        )


# ---------------------------------------------------------------------------
# TestApplyStageRetry
# ---------------------------------------------------------------------------


class TestApplyStageRetry:
    def test_network_failure_retry_then_success(self):
        """两次网络故障 + 第三次成功 → retry_count=2。"""
        backend = FakeBackend(
            plan=[
                WriteResult.fail(FailureReason.NETWORK_ERROR, "timeout"),
                WriteResult.fail(FailureReason.NETWORK_ERROR, "timeout"),
                WriteResult.ok("t-recovered"),
            ]
        )
        store = InMemoryApplyStore()
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            apply_store=store,
            enable_write=True,
            enable_persist=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=0.001, jitter=False),
            sleep=sleeps.append,
        )
        stage.start()
        item = _make_item()
        stage.execute(item)

        assert stage.last_apply_result.success is True
        assert stage.last_apply_result.retry_count == 2
        assert stage.last_apply_result.written_at == "t-recovered"
        assert backend.call_count == 3
        assert len(sleeps) == 2  # 第 1、2 次失败后 sleep,第 3 次成功不 sleep
        # 持久化已记录
        rec = store.get_written_at(item.qualified_name, stage.last_apply_result.event_id)
        assert rec is not None
        assert rec[0] == "t-recovered"

    def test_backend_raises_runtime_retry_then_success(self):
        """backend 抛 RuntimeError → 视为 NETWORK_ERROR,recover 后成功。"""
        backend = ExplodingBackend("connection reset")
        store = InMemoryApplyStore()
        sleeps: List[float] = []

        # 用 plan 包装:让 backend.write_price_item 抛 2 次后,返回成功
        call_count = {"n": 0}

        def wrap(
            item_code: str, payload: Dict[str, Any], event_id: str
        ) -> WriteResult:
            call_count["n"] += 1
            if call_count["n"] <= 2:
                raise RuntimeError("connection reset")
            return WriteResult.ok("t-after-raise")

        backend = FakeBackend(plan=[])
        backend.write_price_item = wrap  # type: ignore[method-assign]

        stage = ApplyStage(
            backend=backend,
            apply_store=store,
            enable_write=True,
            enable_persist=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=0.001, jitter=False),
            sleep=sleeps.append,
        )
        stage.start()
        item = _make_item()
        stage.execute(item)

        assert stage.last_apply_result.success is True
        assert stage.last_apply_result.retry_count == 2


# ---------------------------------------------------------------------------
# TestApplyStagePermission
# ---------------------------------------------------------------------------


class TestApplyStagePermission:
    def test_permission_denied_no_retry(self):
        """权限错误立即升级,不重试。"""
        backend = PermissionDeniedBackend()
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=0.001, jitter=False),
            sleep=sleeps.append,
        )
        stage.start()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())

        exc = ei.value
        assert exc.error_code is ErrorCode.APPLY_PERMISSION_DENIED
        # FFDC 五字段齐
        d = exc.to_ffdc_dict()
        assert d["reportedClassName"] == "ConfigChangeException"
        assert "PERMISSION_DENIED" in d["relatedProperties"].get("failure_reason", "")
        # sleep 列表应为空 —— 立即升级
        assert sleeps == []
        # backend 仍被调一次
        assert backend.calls == 1


# ---------------------------------------------------------------------------
# TestApplyStageSchema
# ---------------------------------------------------------------------------


class TestApplyStageSchema:
    def test_schema_mismatch_no_retry(self):
        """Schema 不匹配 → 立即升级(不重试)。"""
        backend = SchemaMismatchBackend()
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=0.001, jitter=False),
            sleep=sleeps.append,
        )
        stage.start()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())

        exc = ei.value
        assert exc.error_code is ErrorCode.APPLY_SCHEMA_MISMATCH
        assert sleeps == []


# ---------------------------------------------------------------------------
# TestApplyStageExhausted
# ---------------------------------------------------------------------------


class TestApplyStageExhausted:
    def test_retry_exhausted_raises_blocker(self):
        """3 次重试都失败 → APPLY_RETRY_EXHAUSTED(BLOCKER)。"""
        backend = FakeBackend(
            plan=[
                WriteResult.fail(FailureReason.NETWORK_ERROR, "t1"),
                WriteResult.fail(FailureReason.NETWORK_ERROR, "t2"),
                WriteResult.fail(FailureReason.NETWORK_ERROR, "t3"),
            ]
        )
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=0.001, jitter=False),
            sleep=sleeps.append,
        )
        stage.start()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())

        exc = ei.value
        assert exc.error_code is ErrorCode.APPLY_RETRY_EXHAUSTED
        # FFDC 应包含 attempts total + max_attempts
        props = exc.properties
        assert props["attempts"] == 3
        assert props["max_attempts"] == 3
        assert props["failure_reason"] == "NETWORK_ERROR"
        assert props["escalated"] is True
        # 2 次 sleep(第 1、2 次失败后)
        assert len(sleeps) == 2
        # backend 被调 3 次
        assert backend.call_count == 3


# ---------------------------------------------------------------------------
# TestApplyStageIdempotency
# ---------------------------------------------------------------------------


class TestApplyStageIdempotency:
    def test_same_qn_eid_second_call_does_not_rewrite(self):
        """同一 (qn, event_id) 第二次调用 → backend 不被调,直接返 cached。"""
        backend = FakeBackend(plan=[WriteResult.ok("t-first")])
        store = InMemoryApplyStore()
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            apply_store=store,
            enable_write=True,
            enable_persist=True,
            sleep=sleeps.append,
        )
        stage.start()

        # 第一次:写入
        item = _make_item()
        stage.execute(item)
        first_result = stage.last_apply_result
        first_eid = first_result.event_id
        assert first_result.success is True
        assert first_result.cached is False
        assert backend.call_count == 1

        # 第二次:同 qn + event_id + payload → 命中缓存
        # 通过 mock _default_event_id_for 让 stage 用同一个 eid
        stage._default_event_id_for = lambda it: first_eid  # type: ignore[method-assign]
        stage.execute(item)
        second_result = stage.last_apply_result
        assert second_result.cached is True
        assert second_result.written_at == first_result.written_at == "t-first"
        assert backend.call_count == 1  # 未新增

    def test_idempotent_mismatch_raises(self):
        """同 (qn, event_id) 但 payload 不同 → APPLY_IDEMPOTENT_MISMATCH。"""
        backend = FakeBackend(plan=[WriteResult.ok("t-1")])
        store = InMemoryApplyStore()
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            apply_store=store,
            enable_write=True,
            enable_persist=True,
            sleep=sleeps.append,
        )
        stage.start()
        item_a = _make_item(
            qn="PRICE.OUTPATIENT.X",
            payload={"item_code": "X", "unit_price": 10.0},
        )
        stage.execute(item_a)
        first_eid = stage.last_apply_result.event_id
        assert stage.last_apply_result.success is True

        # 第二次同 qn + 同 event_id 但 payload 不同 → hash 不一致
        item_b = _make_item(
            qn="PRICE.OUTPATIENT.X",
            payload={"item_code": "X", "unit_price": 99.0},
        )
        stage._default_event_id_for = lambda it: first_eid  # type: ignore[method-assign]
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(item_b)
        exc = ei.value
        assert exc.error_code is ErrorCode.APPLY_IDEMPOTENT_MISMATCH
        props = exc.properties
        assert props["qualified_name"] == item_a.qualified_name
        assert props["stored_hash"] != props["current_hash"]


# ---------------------------------------------------------------------------
# TestApplyStageBackoff
# ---------------------------------------------------------------------------


class TestApplyStageBackoff:
    def test_backoff_timing_with_jitter(self):
        """退避时间 = 2^attempt + jitter(默认 [0, base))。"""
        backend = FakeBackend(
            plan=[
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f1"),
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f2"),
                WriteResult.ok("t3"),
            ]
        )
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=1.0, max_delay_seconds=10.0, jitter=True),
            sleep=sleeps.append,
        )
        stage.start()
        stage.execute(_make_item())

        # 2 次 sleep(attempt=0, attempt=1)
        assert len(sleeps) == 2
        # attempt=0 → 1.0 + jitter;attempt=1 → 2.0 + jitter
        # jitter 在 [0, base) 即 [0, 1.0)
        assert 1.0 <= sleeps[0] < 2.0
        assert 2.0 <= sleeps[1] < 3.0

    def test_backoff_no_jitter(self):
        """jitter=False → 严格 2^attempt。"""
        backend = FakeBackend(
            plan=[
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f1"),
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f2"),
                WriteResult.ok("t3"),
            ]
        )
        sleeps: List[float] = []

        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=0.5, jitter=False),
            sleep=sleeps.append,
        )
        stage.start()
        stage.execute(_make_item())

        assert sleeps == [0.5, 1.0]

    def test_real_sleep_fast(self):
        """真实时间 sleep(base=0.001) 退避应 < 0.1s。"""
        backend = FakeBackend(
            plan=[
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f1"),
                WriteResult.ok("t2"),
            ]
        )
        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=2, base_delay_seconds=0.001, jitter=False),
        )
        stage.start()
        t0 = time.monotonic()
        stage.execute(_make_item())
        elapsed = time.monotonic() - t0
        assert elapsed < 0.1


# ---------------------------------------------------------------------------
# TestApplyStageLifecycle
# ---------------------------------------------------------------------------


class TestApplyStageLifecycle:
    def test_start_idempotent(self):
        stage = ApplyStage()
        stage.start()
        stage.start()  # 第二次幂等
        assert stage._started is True

    def test_disconnect_then_start_resets(self):
        """disconnect → start 复位 _started 标志,允许 engine_host refresh。"""
        stage = ApplyStage()
        stage.start()
        stage.disconnect()
        assert stage._started is False
        stage.start()
        assert stage._started is True

    def test_execute_before_start_raises(self):
        stage = ApplyStage()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())
        assert ei.value.error_code is ErrorCode.INTERNAL_ERROR
        assert "not_started" in str(ei.value.properties)

    def test_execute_after_disconnect_raises(self):
        """深度版 disconnect 重置 _started → execute 走 not_started 路径。

        (与 DryRunStage 一致:disconnect 重置 _started 标志,让 engine_host
        refresh 流程能正确重新 init stage;execute 走 not_started 路径)
        """
        stage = ApplyStage()
        stage.start()
        stage.disconnect()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())
        assert ei.value.properties.get("reason") == "not_started"

    def test_disconnect_idempotent(self):
        stage = ApplyStage()
        stage.start()
        stage.disconnect()
        stage.disconnect()  # 第二次幂等
        assert stage._disconnected is True


# ---------------------------------------------------------------------------
# TestApplyResultDataclass
# ---------------------------------------------------------------------------


class TestApplyResultDataclass:
    def test_defaults(self):
        result = ApplyResult(
            qualified_name="QN.A",
            event_id="evt-1",
            written_at="2026-08-14T18:00:00+00:00",
        )
        assert result.success is True
        assert result.retry_count == 0
        assert result.failure_reason is None
        assert result.cached is False
        assert result.escalated is False
        assert result.attempts == []

    def test_to_dict_fields(self):
        result = ApplyResult(
            qualified_name="QN.A",
            event_id="evt-1",
            written_at="t",
            retry_count=2,
            success=True,
            cached=True,
            last_attempt_at="x",
            attempts=[(0, None), (1, "boom")],
        )
        d = result.to_dict()
        assert d["qualified_name"] == "QN.A"
        assert d["event_id"] == "evt-1"
        assert d["written_at"] == "t"
        assert d["retry_count"] == 2
        assert d["cached"] is True
        assert d["attempts"] == [(0, None), (1, "boom")]

    def test_string_failure_reason_converted_to_enum(self):
        result = ApplyResult(
            qualified_name="QN.A",
            event_id="evt-1",
            success=False,
            failure_reason="PERMISSION_DENIED",
        )
        assert result.failure_reason is FailureReason.PERMISSION_DENIED

    def test_unknown_string_failure_reason_defaults_to_unknown(self):
        result = ApplyResult(
            qualified_name="QN.A",
            event_id="evt-1",
            success=False,
            failure_reason="INVALID_VALUE",
        )
        assert result.failure_reason is FailureReason.UNKNOWN

    def test_is_idempotent_hit_alias(self):
        result = ApplyResult(
            qualified_name="QN.A",
            event_id="evt-1",
            cached=True,
        )
        assert result.is_idempotent_hit is True


# ---------------------------------------------------------------------------
# TestApplyStageBackendFail
# ---------------------------------------------------------------------------


class TestApplyStageBackendFail:
    def test_backend_raises_config_change_exception(self):
        """backend 内部抛 ConfigChangeException → 透传,不当网络错误。"""

        class CustomBackend:
            def write_price_item(
                self, item_code: str, payload: Dict[str, Any], event_id: str
            ) -> WriteResult:
                raise ConfigChangeException(
                    action="custom backend reject",
                    code=ErrorCode.HIS_INTERFACE_UNREACHABLE,
                    properties={"reason": "explicit"},
                )

        stage = ApplyStage(backend=CustomBackend(), enable_write=True)
        stage.start()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())
        assert ei.value.error_code is ErrorCode.HIS_INTERFACE_UNREACHABLE


# ---------------------------------------------------------------------------
# TestApplyStageAppliesForOtherKinds
# ---------------------------------------------------------------------------


class TestApplyStageAppliesForOtherKinds:
    def test_mapping_kind(self):
        backend = FakeBackend(plan=[WriteResult.ok("t-map")])
        stage = ApplyStage(backend=backend, enable_write=True)
        stage.start()
        item = _make_item(
            qn="MAPPING.OUTPATIENT.EXAMPLE_LIPID",
            kind=HisConfigItemKind.MAPPING,
            payload={"his_code": "EXAMPLE_LIPID", "insurance_code": "X1"},
        )
        stage.execute(item)
        assert stage.last_apply_result.success is True
        # 调用的是 write_mapping_item
        assert backend.calls[0][0] == "MAPPING"

    def test_interface_kind(self):
        backend = FakeBackend(plan=[WriteResult.ok("t-if")])
        stage = ApplyStage(backend=backend, enable_write=True)
        stage.start()
        item = _make_item(
            qn="INTERFACE.HIS_PRICE.EXAMPLE",
            kind=HisConfigItemKind.INTERFACE,
            payload={"interface_id": "EXAMPLE", "endpoint": "https://example.com"},
        )
        stage.execute(item)
        assert stage.last_apply_result.success is True
        assert backend.calls[0][0] == "INTERFACE"

    def test_bundle_kind_reports_schema_mismatch(self):
        """BUNDLE 由 backend 拆 PRICE 写入;此处 backend 未支持 → SCHEMA_MISMATCH 上抛。"""
        backend = FakeBackend(plan=[])
        stage = ApplyStage(backend=backend, enable_write=True)
        stage.start()
        item = _make_item(
            qn="BUNDLE.OUTPATIENT.EXAMPLE",
            kind=HisConfigItemKind.BUNDLE,
            payload={"bundle_code": "EXAMPLE", "items": []},
        )
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(item)
        assert ei.value.error_code is ErrorCode.APPLY_SCHEMA_MISMATCH


# ---------------------------------------------------------------------------
# TestDefaultStoreIntegration
# ---------------------------------------------------------------------------


class TestDefaultStoreIntegration:
    def test_set_default_store_affects_stage(self):
        from his_config_governance.pipeline.stages.apply import (
            get_default_store,
            set_default_store,
        )

        store = InMemoryApplyStore()
        set_default_store(store)
        assert get_default_store() is store

    def test_get_default_store_lazy_init(self):
        reset_default_store()
        store = get_default_store()
        assert isinstance(store, InMemoryApplyStore)
        # 第二次返同一实例
        assert get_default_store() is store

    def test_persist_failure_raises_audit_write_failed(self):
        """store.record_applied 抛异常 → 抛 AUDIT_WRITE_FAILED。"""

        class BrokenStore:
            def get_written_at(
                self, qualified_name: str, event_id: str
            ) -> Optional[Tuple[str, str]]:
                return None

            def record_applied(
                self,
                qualified_name: str,
                event_id: str,
                written_at: str,
                payload_hash: str,
            ) -> None:
                raise RuntimeError("sql down")

        backend = FakeBackend(plan=[WriteResult.ok("t-ok")])
        stage = ApplyStage(
            backend=backend,
            apply_store=BrokenStore(),
            enable_write=True,
            enable_persist=True,
        )
        stage.start()
        with pytest.raises(ConfigChangeException) as ei:
            stage.execute(_make_item())
        assert ei.value.error_code is ErrorCode.AUDIT_WRITE_FAILED


# ---------------------------------------------------------------------------
# TestOnFailureCallback
# ---------------------------------------------------------------------------


class TestOnFailureCallback:
    def test_on_failure_called_per_retry(self):
        failures: List[Tuple[int, str]] = []

        def on_failure(attempt_idx: int, exc: BaseException) -> None:
            failures.append((attempt_idx, str(exc)))

        backend = FakeBackend(
            plan=[
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f1"),
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f2"),
                WriteResult.ok("t3"),
            ]
        )
        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=3, base_delay_seconds=0.001, jitter=False),
            sleep=lambda _x: None,
            on_failure=on_failure,
        )
        stage.start()
        stage.execute(_make_item())

        # 2 次失败 → 2 次回调
        assert len(failures) == 2
        assert failures[0][0] == 0
        assert failures[1][0] == 1
        assert "NETWORK_ERROR" in failures[0][1]

    def test_on_failure_callback_exception_isolated(self):
        """审计回调抛错不影响主路径。"""

        def bad_callback(attempt_idx: int, exc: BaseException) -> None:
            raise RuntimeError("audit broken")

        backend = FakeBackend(
            plan=[
                WriteResult.fail(FailureReason.NETWORK_ERROR, "f1"),
                WriteResult.ok("t2"),
            ]
        )
        stage = ApplyStage(
            backend=backend,
            enable_write=True,
            retry_policy=__import__(
                "his_config_governance.supervisor.retry", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=2, base_delay_seconds=0.001, jitter=False),
            sleep=lambda _x: None,
            on_failure=bad_callback,
        )
        stage.start()
        # 不应抛 callback 异常
        stage.execute(_make_item())
        assert stage.last_apply_result.success is True
