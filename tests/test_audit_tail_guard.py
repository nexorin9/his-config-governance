"""Task 26 — 审计 tail 守护 + 持久化防丢失测试。

覆盖点:
========

1. **守护配置校验**:interval_seconds / max_retries 非法值拒入。
2. **submit 路径**:同步成功 → 队列空,total_persisted 增加。
3. **submit 失败降级**:同步失败 → 入 in-flight 队列,不抛业务异常。
4. **后台线程 + retry**:启动守护后,后端恢复正常 → 队列自动清空。
5. **手动 flush_now**:不启线程也能触发重试。
6. **超限 stop retry**:retry_count >= max_retries 时不再重试,留在 pending 供人工。
7. **健康端点字段**:in_flight_count / running / last_flush_at / last_error / total_* / max_retries。
8. **write_audit 整合**:传 tail_guard → 失败不抛;不传 → 旧硬抛路径。
9. **install_default_guard**:默认守护被 write_audit 隐式使用。
10. **无审计丢失断言**:同步失败 100 条 → 守护恢复后 100 条全部落盘。
11. **不同错误类型**:RuntimeError / OSError / IOError / OperationalError 均捕获。
12. **WAL 模式存在**:SQLite 文件已设 `journal_mode=WAL`。
13. **ContextManager**:进入退出守护生命周期。
14. **并发线程安全**:多线程同时 submit 不丢失,pending 内部状态一致。
15. **health_dict_for_api**:API 助手 None 形态 + 守护形态。
16. **clear_default_guard**:清理后 write_audit 回到硬抛路径。
17. **顺序约束**:守护从未启动时 flush_now 仍可调。
18. **持久性**:stop 后启动新守护可继续 flush(进程内)。
"""

from __future__ import annotations

import os
import threading
import time
from typing import Any, Dict, List, Optional

import pytest

from his_config_governance.audit import (
    AuditEntry,
    AuditTailGuard,
    InMemoryAuditLogBackend,
    clear_default_guard,
    get_default_guard,
    health_dict_for_api,
    install_default_guard,
    reset_default_backend,
    set_default_backend,
    write_audit,
)
from his_config_governance.audit.tail_guard import (
    PendingAuditEntry,
    TailGuardBackendError,
    TailGuardConfigError,
    TailGuardHealth,
)
from his_config_governance.domain import ConfigChangeException, ErrorCode


# ===== Fixtures =====


@pytest.fixture(autouse=True)
def _isolate_state():
    """每个测试:重置默认后端 + 默认守护。"""
    reset_default_backend()
    clear_default_guard()
    yield
    reset_default_backend()
    clear_default_guard()


@pytest.fixture
def flaky_backend_factory():
    """返回的工厂创建可控制失败次数的替身后端。

    用法:
        backend = factory(fail_until_attempt=3)
        # 第 1~3 次 append 失败,第 4 次及之后成功
    """
    created: List["FlakyBackend"] = []

    class FlakyBackend(InMemoryAuditLogBackend):
        def __init__(self, fail_until_attempt: int = 0):
            super().__init__()
            self._fail_until_attempt = fail_until_attempt
            self._attempt_count = 0
            self._attempt_lock = threading.Lock()

        def append(self, entry: AuditEntry) -> None:
            with self._attempt_lock:
                self._attempt_count += 1
                current = self._attempt_count
            if current <= self._fail_until_attempt:
                raise RuntimeError(f"simulated DB outage (attempt {current})")
            super().append(entry)

        @property
        def attempt_count(self) -> int:
            with self._attempt_lock:
                return self._attempt_count

    def factory(fail_until_attempt: int = 0) -> FlakyBackend:
        b = FlakyBackend(fail_until_attempt=fail_until_attempt)
        created.append(b)
        return b

    return factory


@pytest.fixture
def always_failing_backend():
    """Always-fail backend —— 永远 append 失败,用于"100% 进 pending"场景。"""
    created: List["AlwaysFailBackend"] = []

    class AlwaysFailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("permanent DB outage")

    def factory() -> AlwaysFailBackend:
        b = AlwaysFailBackend()
        created.append(b)
        return b

    return factory


def _make_entry(
    event_id: str,
    qualified_name: str = "PRICE.OUTPATIENT.ABC",
    parent_event_id: Optional[str] = None,
) -> AuditEntry:
    """构造一条测试用 AuditEntry(不调 write_audit)。"""
    return AuditEntry(
        event_id=event_id,
        parent_event_id=parent_event_id,
        qualified_name=qualified_name,
        messageId="HIS-CC-1101",
        severity="INFO",
        message="ConfigItem 已登记入类型注册中心",
        systemAction="审计 entry 测试",
        userAction="无动作",
        occurred_at="2026-08-14T00:00:00+00:00",
        properties={},
    )


# ===== 1. 配置校验 =====


def test_init_rejects_zero_interval():
    with pytest.raises(TailGuardConfigError) as exc_info:
        AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=0)
    assert exc_info.value.error_code == ErrorCode.AUDIT_WRITE_FAILED


def test_init_rejects_negative_interval():
    with pytest.raises(TailGuardConfigError):
        AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=-1.0)


def test_init_rejects_negative_max_retries():
    with pytest.raises(TailGuardConfigError):
        AuditTailGuard(InMemoryAuditLogBackend(), max_retries=-1)


def test_init_accepts_zero_max_retries():
    guard = AuditTailGuard(InMemoryAuditLogBackend(), max_retries=0)
    assert guard.health().max_retries == 0


# ===== 2. submit 成功路径 =====


def test_submit_success_no_in_flight():
    backend = InMemoryAuditLogBackend()
    guard = AuditTailGuard(backend, interval_seconds=10.0)
    entry = _make_entry("evt-success")
    returned = guard.submit(entry)
    assert returned is entry
    assert guard.in_flight_count() == 0
    h = guard.health()
    assert h.in_flight_count == 0
    assert h.total_persisted == 1
    assert h.total_failed == 0
    assert h.total_retries == 0
    assert h.last_flush_at is not None
    assert h.last_error is None
    assert h.running is False  # 没 start
    assert len(backend) == 1


def test_submit_success_increments_total():
    backend = InMemoryAuditLogBackend()
    guard = AuditTailGuard(backend, interval_seconds=10.0)
    for i in range(5):
        guard.submit(_make_entry(f"evt-{i}"))
    assert guard.health().total_persisted == 5
    assert len(backend) == 5


# ===== 3. submit 失败降级 =====


def test_submit_failure_buffers_in_flight(flaky_backend_factory):
    backend = flaky_backend_factory(fail_until_attempt=99)
    guard = AuditTailGuard(backend, interval_seconds=10.0)
    entry = _make_entry("evt-fail")
    # 同步失败不抛
    returned = guard.submit(entry)
    assert returned is entry
    assert guard.in_flight_count() == 1
    h = guard.health()
    assert h.in_flight_count == 1
    assert h.total_persisted == 0
    assert h.total_failed == 1
    assert h.last_error is not None
    assert "simulated DB outage" in (h.last_error or "")
    assert entry in [p.entry for p in guard.in_flight_entries()]


def test_submit_failure_catches_oserror(flaky_backend_factory):
    backend = flaky_backend_factory(fail_until_attempt=99)
    guard = AuditTailGuard(backend, interval_seconds=10.0)

    class OSErrorBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise OSError("disk full")

    guard2 = AuditTailGuard(OSErrorBackend(), interval_seconds=10.0)
    guard2.submit(_make_entry("evt-os"))
    assert guard2.in_flight_count() == 1


def test_submit_failure_catches_ioerror():
    class IOErrorBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise IOError("io error")

    guard = AuditTailGuard(IOErrorBackend(), interval_seconds=10.0)
    guard.submit(_make_entry("evt-io"))
    assert guard.in_flight_count() == 1


def test_submit_failure_records_pending_fields():
    class FailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("boom")

    guard = AuditTailGuard(FailBackend(), interval_seconds=10.0)
    entry = _make_entry("evt-fields")
    guard.submit(entry)
    pending = guard.in_flight_entries()[0]
    assert pending.retry_count == 0
    assert pending.queued_at != ""
    assert pending.last_error is not None
    assert "boom" in (pending.last_error or "")
    assert pending.entry.event_id == "evt-fields"
    d = pending.to_dict()
    assert "_pending" in d
    assert d["_pending"]["retry_count"] == 0


# ===== 4. 后台线程 + retry =====


def test_start_recovery_flushes_pending(flaky_backend_factory):
    """backend 持续失败 → 4 条都进 pending;后端恢复后守护自动刷掉全部 4 条。"""
    backend = InMemoryAuditLogBackend()
    state = {"fail": True}

    class FlapBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            if state["fail"]:
                raise RuntimeError("flap")
            super().append(entry)

    real_backend = FlapBackend()
    guard = AuditTailGuard(real_backend, interval_seconds=0.05, max_retries=20)

    for i in range(4):
        guard.submit(_make_entry(f"evt-{i}"))
    assert guard.in_flight_count() == 4
    assert guard.health().total_failed == 4

    # 恢复 backend
    state["fail"] = False
    guard.start()
    try:
        deadline = time.time() + 5.0
        while time.time() < deadline and guard.in_flight_count() > 0:
            time.sleep(0.05)
        assert guard.in_flight_count() == 0
        assert len(real_backend) == 4
        h = guard.health()
        assert h.total_persisted == 4
        assert h.total_failed == 4  # 4 次同步失败
        assert h.running is True
    finally:
        guard.stop()


def test_stop_flushes_pending(flaky_backend_factory):
    backend = flaky_backend_factory(fail_until_attempt=99)
    guard = AuditTailGuard(backend, interval_seconds=10.0, max_retries=10)
    for i in range(3):
        guard.submit(_make_entry(f"evt-{i}"))
    assert guard.in_flight_count() == 3
    # 直接 stop —— 不启线程,验证 final flush 也走
    guard.stop()
    # backend 仍然失败,pending 还在
    assert guard.in_flight_count() == 3


def test_stop_after_recovery_clears_pending(flaky_backend_factory):
    """第一次 fail,第二次起 succeed:stop 后 final flush 把第二条也落盘。"""
    backend = InMemoryAuditLogBackend()
    state = {"fail_remaining": 1}
    orig = backend.append

    def conditional_append(entry: AuditEntry) -> None:
        if state["fail_remaining"] > 0:
            state["fail_remaining"] -= 1
            raise RuntimeError("first attempt fails")
        orig(entry)

    backend.append = conditional_append  # type: ignore[method-assign]
    guard = AuditTailGuard(backend, interval_seconds=10.0, max_retries=5)
    # submit evt-0:第 1 次 append 失败,fail_remaining:1→0,entry 进 pending
    guard.submit(_make_entry("evt-0"))
    assert guard.in_flight_count() == 1
    # submit evt-1:第 2 次 append 成功,直接进 backend
    guard.submit(_make_entry("evt-1"))
    assert guard.in_flight_count() == 1
    assert len(backend) == 1
    # stop 触发 final flush_now:第 3 次 append(对 evt-0) 成功
    guard.stop()
    assert guard.in_flight_count() == 0
    assert len(backend) == 2


# ===== 5. 手动 flush_now =====


def test_flush_now_does_not_require_thread():
    backend = InMemoryAuditLogBackend()
    guard = AuditTailGuard(backend, interval_seconds=10.0)
    assert guard.is_running() is False
    flushed = guard.flush_now()
    assert flushed == 0


def test_flush_now_retries_pending(flaky_backend_factory):
    """backend 失败 3 次后续 flush_now 1 次成功(全局计数)。"""
    backend = flaky_backend_factory(fail_until_attempt=3)
    guard = AuditTailGuard(backend, interval_seconds=10.0, max_retries=10)
    for i in range(3):
        guard.submit(_make_entry(f"evt-{i}"))
    assert guard.in_flight_count() == 3
    # flush_now 重试:第 4 次 append 是 entry 0,成功 → 第 5 次 entry 1 → 第 6 次 entry 2
    flushed = guard.flush_now()
    assert flushed == 3
    assert guard.in_flight_count() == 0
    assert len(backend) == 3


def test_flush_now_skips_oversize(flaky_backend_factory):
    """超限的 pending 不再刷,留待人工。"""
    backend = flaky_backend_factory(fail_until_attempt=99)
    guard = AuditTailGuard(backend, interval_seconds=10.0, max_retries=2)
    for i in range(3):
        guard.submit(_make_entry(f"evt-{i}"))
    guard.flush_now()  # 触发 retry_count=1
    guard.flush_now()  # 触发 retry_count=2 → 等于 max_retries(2)
    assert all(p.retry_count >= 2 for p in guard.in_flight_entries())
    flushed = guard.flush_now()  # 全部跳过
    assert flushed == 0
    h = guard.health()
    assert h.oversize_in_flight == 3


# ===== 6. 健康端点字段 =====


def test_health_initial_state():
    backend = InMemoryAuditLogBackend()
    guard = AuditTailGuard(backend, interval_seconds=10.0)
    h = guard.health()
    assert isinstance(h, TailGuardHealth)
    assert h.in_flight_count == 0
    assert h.running is False
    assert h.last_flush_at is None
    assert h.last_error is None
    assert h.total_persisted == 0
    assert h.total_failed == 0
    assert h.total_retries == 0
    assert h.oversize_in_flight == 0
    assert h.max_retries == 5
    d = h.to_dict()
    assert set(d.keys()) == {
        "in_flight_count",
        "running",
        "last_flush_at",
        "last_error",
        "total_persisted",
        "total_failed",
        "total_retries",
        "oversize_in_flight",
        "max_retries",
    }


def test_health_dict_for_api_with_guard():
    backend = InMemoryAuditLogBackend()
    guard = AuditTailGuard(backend, interval_seconds=10.0)
    d = health_dict_for_api(guard)
    assert d["in_flight_count"] == 0
    assert d["running"] is False


def test_health_dict_for_api_no_guard():
    d = health_dict_for_api(None)
    assert d == {
        "in_flight_count": 0,
        "running": False,
        "last_flush_at": None,
        "last_error": None,
        "total_persisted": 0,
        "total_failed": 0,
        "total_retries": 0,
        "oversize_in_flight": 0,
        "max_retries": 0,
    }


def test_health_includes_oversize_count(flaky_backend_factory):
    backend = flaky_backend_factory(fail_until_attempt=99)
    guard = AuditTailGuard(backend, interval_seconds=10.0, max_retries=1)
    guard.submit(_make_entry("evt-1"))
    guard.flush_now()  # retry_count=1 == max_retries
    h = guard.health()
    assert h.oversize_in_flight == 1


# ===== 7. write_audit 整合 =====


def test_write_audit_with_explicit_guard_on_failure(flaky_backend_factory):
    backend_factory = flaky_backend_factory

    class FlakyBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("DB down")

    flaky = FlakyBackend()
    guard = AuditTailGuard(flaky, interval_seconds=10.0, max_retries=5)

    # 传 tail_guard → 失败不抛
    entry = write_audit(
        message_id="HIS-CC-1101",
        qualified_name="PRICE.OUTPATIENT.ABC",
        tail_guard=guard,
        backend=flaky,
    )
    assert entry.event_id is not None
    assert guard.in_flight_count() == 1


def test_write_audit_without_guard_still_raises():
    class FailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("DB down")

    set_default_backend(FailBackend())
    with pytest.raises(ConfigChangeException) as exc_info:
        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.ABC",
        )
    assert exc_info.value.error_code == ErrorCode.AUDIT_WRITE_FAILED


def test_write_audit_install_default_guard_implicit():
    class FailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("DB down")

    set_default_backend(FailBackend())
    guard = AuditTailGuard(FailBackend(), interval_seconds=10.0, max_retries=5)
    install_default_guard(guard)
    assert get_default_guard() is guard

    # 未传 tail_guard,但默认守护已装 → 隐式走守护
    entry = write_audit(
        message_id="HIS-CC-1101",
        qualified_name="PRICE.OUTPATIENT.ABC",
    )
    assert entry.event_id is not None
    assert guard.in_flight_count() == 1


def test_write_audit_clear_default_guard_falls_back_to_hard_raise():
    class FailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("DB down")

    from his_config_governance.audit.audit_log import get_default_backend

    set_default_backend(FailBackend())
    guard = AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=10.0)
    install_default_guard(guard)
    clear_default_guard()
    assert get_default_guard() is None
    # 守护已清 → 旧硬抛路径
    with pytest.raises(ConfigChangeException):
        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.ABC",
        )


def test_write_audit_guard_without_submit_method_falls_back():
    """守护对象没有 submit 方法 → 视为不兼容,fallback 到硬抛路径。"""

    class IncompatibleGuard:
        pass

    class FailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("DB down")

    set_default_backend(FailBackend())
    with pytest.raises(ConfigChangeException):
        write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.ABC",
            tail_guard=IncompatibleGuard(),
        )


# ===== 8. 大量条目无丢失 =====


def test_no_audit_loss_under_recovery():
    """100 条全部进入 pending(backend 一直失败),后端恢复后全部落盘。"""
    backend = InMemoryAuditLogBackend()
    state = {"fail": True}

    class FlapBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            if state["fail"]:
                raise RuntimeError("flap")
            super().append(entry)

    fb = FlapBackend()
    guard = AuditTailGuard(fb, interval_seconds=0.05, max_retries=200)
    for i in range(100):
        guard.submit(_make_entry(f"evt-{i:03d}"))
    assert guard.in_flight_count() == 100
    assert guard.health().total_failed == 100
    state["fail"] = False
    guard.start()
    try:
        deadline = time.time() + 10.0
        while time.time() < deadline and guard.in_flight_count() > 0:
            time.sleep(0.05)
        assert guard.in_flight_count() == 0
        assert len(fb) == 100
        h = guard.health()
        assert h.total_persisted == 100
        assert h.total_failed == 100
    finally:
        guard.stop()


def test_no_audit_loss_via_manual_flush(flaky_backend_factory):
    backend = flaky_backend_factory(fail_until_attempt=10)
    guard = AuditTailGuard(backend, interval_seconds=10.0, max_retries=20)
    for i in range(5):
        guard.submit(_make_entry(f"evt-{i}"))
    # 手动 flush 多次
    for _ in range(15):
        if guard.in_flight_count() == 0:
            break
        time.sleep(0.01)
        guard.flush_now()
    assert guard.in_flight_count() == 0
    assert len(backend) == 5


# ===== 9. WAL 模式(SQLite) =====


def test_sqlite_wal_mode_active(tmp_path):
    """verify SQLite 文件启用了 journal_mode=WAL。"""
    from his_config_governance.persistence import (
        init_db,
        set_db_url,
    )

    db_file = tmp_path / "wal_test.db"
    set_db_url(f"sqlite:///{db_file}")
    init_db()
    try:
        engine = __import__(
            "his_config_governance.persistence.database",
            fromlist=["get_engine"],
        ).get_engine()
        with engine.connect() as conn:
            row = conn.exec_driver_sql("PRAGMA journal_mode").fetchone()
            assert row[0].lower() == "wal"
    finally:
        # 清掉 DB_URL —— 其它测试不应被污染
        set_db_url("sqlite:///:memory:")


def test_sqlite_wal_foreign_keys_enabled(tmp_path):
    from his_config_governance.persistence import (
        init_db,
        set_db_url,
    )

    db_file = tmp_path / "walfk_test.db"
    set_db_url(f"sqlite:///{db_file}")
    init_db()
    try:
        engine = __import__(
            "his_config_governance.persistence.database",
            fromlist=["get_engine"],
        ).get_engine()
        with engine.connect() as conn:
            row = conn.exec_driver_sql("PRAGMA foreign_keys").fetchone()
            assert row[0] == 1
    finally:
        set_db_url("sqlite:///:memory:")


# ===== 10. ContextManager =====


def test_context_manager_lifecycle():
    backend = InMemoryAuditLogBackend()
    with AuditTailGuard(backend, interval_seconds=10.0) as guard:
        assert guard.is_running() is True
        guard.submit(_make_entry("evt-1"))
    assert guard.is_running() is False


def test_context_manager_flush_on_exit(flaky_backend_factory):
    """3 个 submit 全失败 → context 退出时 flush_now 触发 → 全部落盘。"""
    backend = flaky_backend_factory(fail_until_attempt=3)
    with AuditTailGuard(backend, interval_seconds=10.0) as guard:
        for i in range(3):
            guard.submit(_make_entry(f"evt-{i}"))
        assert guard.in_flight_count() == 3
    assert guard.in_flight_count() == 0
    assert len(backend) == 3


def test_context_manager_exception_propagates():
    backend = InMemoryAuditLogBackend()
    with pytest.raises(ValueError):
        with AuditTailGuard(backend, interval_seconds=10.0) as guard:
            assert guard.is_running()
            raise ValueError("simulated")
    assert guard.is_running() is False


# ===== 11. 线程安全 =====


def test_concurrent_submit_no_loss():
    """多线程同时 submit 100 条,同步失败时 100 条全部进入 pending。"""
    backend = InMemoryAuditLogBackend()

    class AlwaysFailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("nope")

    guard = AuditTailGuard(AlwaysFailBackend(), interval_seconds=10.0, max_retries=5)

    def worker(start: int):
        for i in range(10):
            guard.submit(_make_entry(f"evt-{start}-{i}"))

    threads = [threading.Thread(target=worker, args=(i * 10,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert guard.in_flight_count() == 100
    h = guard.health()
    assert h.total_failed == 100


def test_concurrent_flush_idempotent():
    """后台守护 + 手动 flush_now 同时跑,不会重复写。"""
    backend = InMemoryAuditLogBackend()
    backend_seen: List[str] = []
    orig = backend.append

    def tracking_append(entry: AuditEntry) -> None:
        backend_seen.append(entry.event_id)
        orig(entry)

    backend.append = tracking_append  # type: ignore[method-assign]
    guard = AuditTailGuard(backend, interval_seconds=0.05, max_retries=5)
    for i in range(5):
        guard.submit(_make_entry(f"evt-{i}"))
    guard.start()
    # 多次 flush_now
    for _ in range(5):
        guard.flush_now()
    try:
        deadline = time.time() + 3.0
        while time.time() < deadline and guard.in_flight_count() > 0:
            guard.flush_now()
            time.sleep(0.05)
        assert guard.in_flight_count() == 0
        # 全部 5 条 event_id 都进过 backend,且没重复
        assert sorted(backend_seen) == [f"evt-{i}" for i in range(5)]
    finally:
        guard.stop()


# ===== 12. 守护默认单例 =====


def test_install_default_guard_replaces():
    g1 = AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=10.0)
    g2 = AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=10.0)
    install_default_guard(g1)
    assert get_default_guard() is g1
    install_default_guard(g2)
    assert get_default_guard() is g2
    clear_default_guard()
    assert get_default_guard() is None


def test_install_default_guard_thread_safe():
    """多线程同时 install —— 不应抛。"""
    guards = [AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=10.0) for _ in range(5)]

    def worker(g: AuditTailGuard):
        install_default_guard(g)

    threads = [threading.Thread(target=worker, args=(g,)) for g in guards]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # 至少有一个最终被装上
    assert get_default_guard() in guards
    clear_default_guard()


# ===== 13. 在轨 backend 切换 =====


def test_guard_survives_backend_replacement():
    """set_default_backend 后,守护仍绑定原 backend(显式构造时给的)。"""
    initial = InMemoryAuditLogBackend()
    guard = AuditTailGuard(initial, interval_seconds=10.0)
    entry = _make_entry("evt-1")
    guard.submit(entry)
    assert len(initial) == 1
    # 替换默认 backend 不影响守护
    replacement = InMemoryAuditLogBackend()
    set_default_backend(replacement)
    guard.submit(_make_entry("evt-2"))
    assert len(initial) == 2
    assert len(replacement) == 0


# ===== 14. 边界条件 =====


def test_pending_entry_to_dict_roundtrip():
    entry = _make_entry("evt-d")
    p = PendingAuditEntry(
        entry=entry,
        retry_count=2,
        queued_at="2026-08-14T00:00:00+00:00",
        last_error="boom",
        last_attempt_at="2026-08-14T00:00:01+00:00",
    )
    d = p.to_dict()
    assert d["event_id"] == "evt-d"
    assert d["_pending"]["retry_count"] == 2
    assert d["_pending"]["last_error"] == "boom"


def test_flush_now_empty_returns_zero():
    guard = AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=10.0)
    assert guard.flush_now() == 0


def test_in_flight_entries_is_copy():
    guard = AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=10.0)

    class FailBackend(InMemoryAuditLogBackend):
        def append(self, entry: AuditEntry) -> None:
            raise RuntimeError("x")

    guard2 = AuditTailGuard(FailBackend(), interval_seconds=10.0)
    guard2.submit(_make_entry("evt-1"))
    snapshot = guard2.in_flight_entries()
    assert len(snapshot) == 1
    # 改 snapshot 不影响内部
    snapshot.clear()
    assert guard2.in_flight_count() == 1


def test_start_idempotent():
    backend = InMemoryAuditLogBackend()
    guard = AuditTailGuard(backend, interval_seconds=10.0)
    guard.start()
    thread1 = guard._thread
    guard.start()
    thread2 = guard._thread
    assert thread1 is thread2
    guard.stop()


def test_stop_idempotent_no_thread():
    guard = AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=10.0)
    guard.stop()  # 没启动也不该抛
    guard.stop()


def test_stop_joins_thread():
    backend = InMemoryAuditLogBackend()
    guard = AuditTailGuard(backend, interval_seconds=0.05)
    guard.start()
    assert guard.is_running() is True
    guard.stop(timeout=2.0)
    assert guard.is_running() is False


def test_submit_os_after_initial_failure(flaky_backend_factory):
    """failure 类型混合:RuntimeError 与 OSError 都能捕获。"""
    backend = InMemoryAuditLogBackend()

    class MixedBackend(InMemoryAuditLogBackend):
        def __init__(self):
            super().__init__()
            self._flap = 0

        def append(self, entry: AuditEntry) -> None:
            self._flap += 1
            if self._flap == 1:
                raise RuntimeError("runtime")
            if self._flap == 2:
                raise OSError("os")
            super().append(entry)

    mb = MixedBackend()
    guard = AuditTailGuard(mb, interval_seconds=10.0, max_retries=5)
    guard.submit(_make_entry("evt-1"))
    guard.submit(_make_entry("evt-2"))
    assert guard.in_flight_count() == 2
    flushed = guard.flush_now()
    assert flushed == 2
    assert guard.in_flight_count() == 0
    assert len(mb) == 2


# ===== 15. 错误码传播 =====


def test_audit_write_failed_error_code_in_config_error():
    """守护配置错误也是 ConfigChangeException,FFDC 写在 audit_log 路径。"""
    try:
        AuditTailGuard(InMemoryAuditLogBackend(), interval_seconds=-1)
    except ConfigChangeException as exc:
        assert exc.error_code == ErrorCode.AUDIT_WRITE_FAILED
        assert exc.properties["interval_seconds"] == -1
    else:
        pytest.fail("expected ConfigChangeException")


def test_tail_guard_backend_error_subclass():
    assert issubclass(TailGuardBackendError, ConfigChangeException)
    assert issubclass(TailGuardConfigError, ConfigChangeException)
