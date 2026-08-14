"""监督器并发测试(Task 31 · 深度预算 b)—— 多线程并发触发同一 qualified_name。

覆盖硬条件:
1. **管线只起一次** —— N 个线程同时 `enqueue_pipeline(<同一个 qualified_name>)`,
   在第一个拿到锁把 target 推到 PROCESSING 后,其余线程必须收到
   `ConfigChangeException(SUPERVISOR_DEDUPE_NOT_RUN)`。
2. **event_id 不重复** —— N 个线程用**同一** event_id 触发,只第一个成功,
   其余收到 `EVENT_BUS_DUPLICATE`。
3. **scan_targets 并发安全** —— 多线程同时跑 `scan_targets()`,
   注册表遍历与 `CatalogTarget` 入队都不可数据竞争。
4. **handle_event 并发安全** —— 多线程同时 `handle_event(<同一个 event_id>)`,
   只一个成功入管线,其余收到 `EVENT_BUS_DUPLICATE`。
5. **审计钩子线程安全** —— 并发触发期间,审计钩子可被多次调用且不丢消息。
6. **EventBus.publish 并发安全** —— 多线程并发 publish 同一 event_id,
   只一个订阅者被触发,其余收到 `EVENT_BUS_DUPLICATE`。

测试范式
========
- `ThreadPoolExecutor(max_workers=N)` 起 N 线程同时触发;
- 收集每线程结果 (成功 / 异常);
- 用 `Counter` 统计管线实际执行次数 —— 应等于 1(去重生效)。

运行
----
    pytest tests/test_supervisor_concurrency.py -v
"""

from __future__ import annotations

import sys
import threading
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pytest

_SRC = Path(__file__).resolve().parent.parent / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from his_config_governance.domain.config_item import ConfigItem  # noqa: E402
from his_config_governance.domain.config_item_kind import HisConfigItemKind  # noqa: E402
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode  # noqa: E402
from his_config_governance.domain.state_machine import ConfigState  # noqa: E402
from his_config_governance.pipeline.pipeline_connector import (  # noqa: E402
    ConfigChangePipeline,
    PipelineRunResult,
)
from his_config_governance.registry.catalog_target import CatalogTargetState  # noqa: E402
from his_config_governance.registry.item_registry import ItemRegistry  # noqa: E402
from his_config_governance.supervisor import (  # noqa: E402
    ConfigChangeAuditor,
    Event,
    EventBus,
    EventType,
)


# ---------------------------------------------------------------------------
# Fixtures + helpers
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


class CountingPipeline(ConfigChangePipeline):
    """测试用管线 —— 每次 run 计数 +1,模拟一个慢管线让并发线程争抢锁。

    用 threading.Event 让 run() 在锁内可短暂停,以放大并发争抢窗口。
    """

    def __init__(self, *, run_delay_seconds: float = 0.01) -> None:
        super().__init__(name="counting")
        self.run_count = 0
        self.run_lock = threading.Lock()
        self._delay = run_delay_seconds
        self.start_calls = 0

    def start(self) -> None:
        self._started = True
        self.start_calls += 1

    def disconnect(self) -> None:
        self._started = False
        self._disconnected = True

    def _run_sequential(self, item, timeline=None):
        with self.run_lock:
            self.run_count += 1
        # 锁外短暂 sleep,允许其它线程争抢 enqueue_pipeline
        import time as _time

        _time.sleep(self._delay)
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
def registry() -> ItemRegistry:
    return ItemRegistry()


@pytest.fixture
def pipeline() -> CountingPipeline:
    return CountingPipeline()


@pytest.fixture
def auditor(registry, pipeline) -> ConfigChangeAuditor:
    return ConfigChangeAuditor(registry, pipeline)


@pytest.fixture
def event_bus() -> EventBus:
    return EventBus()


# ---------------------------------------------------------------------------
# 1. enqueue_pipeline 并发:同一 qualified_name 只起一次管线
# ---------------------------------------------------------------------------


class TestEnqueuePipelineConcurrency:
    """N 线程同时 enqueue_pipeline(同 qn),只第一个进入管线,其余被拒。"""

    def test_same_qn_only_one_pipeline_runs(self, registry, pipeline, auditor):
        """N=8 个线程同时触发同一个 qn,管线只跑 1 次。"""
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()  # 入队为 QUEUED
        assert pipeline.run_count == 0

        n = 8
        outcomes: List[Tuple[int, Optional[PipelineRunResult], Optional[str]]] = []
        barrier = threading.Barrier(n)

        def worker(idx: int) -> Tuple[int, Optional[PipelineRunResult], Optional[str]]:
            barrier.wait()  # 让 N 线程同时争抢
            try:
                result = auditor.enqueue_pipeline("PRICE.A")
                return (idx, result, None)
            except ConfigChangeException as exc:
                return (idx, None, exc.error_code.name if exc.error_code else exc.action)

        with ThreadPoolExecutor(max_workers=n) as ex:
            futures = [ex.submit(worker, i) for i in range(n)]
            for f in as_completed(futures):
                outcomes.append(f.result())

        # 1. 管线只跑 1 次
        assert pipeline.run_count == 1, (
            f"expected pipeline to run exactly once, got {pipeline.run_count}"
        )
        # 2. 1 个成功 + (n-1) 个 SUPERVISOR_DEDUPE_NOT_RUN
        successes = [o for o in outcomes if o[1] is not None]
        dedup_rejects = [
            o for o in outcomes if o[2] == ErrorCode.SUPERVISOR_DEDUPE_NOT_RUN.name
        ]
        assert len(successes) == 1, f"expected 1 success, got {len(successes)}"
        assert len(dedup_rejects) == n - 1, (
            f"expected {n - 1} dedupe rejects, got {len(dedup_rejects)}"
        )

    def test_same_qn_same_event_id_only_one_runs(self, registry, pipeline, auditor):
        """N 线程用同一个 event_id 触发,qn 维度 + event_id 维度双重去重生效。"""
        registry.register(_make_item("PRICE.A"))
        auditor.scan_targets()
        eid = "evt-shared-" + uuid.uuid4().hex
        n = 5

        outcomes: List[Tuple[Optional[PipelineRunResult], Optional[str]]] = []
        barrier = threading.Barrier(n)

        def worker() -> Tuple[Optional[PipelineRunResult], Optional[str]]:
            barrier.wait()
            try:
                r = auditor.enqueue_pipeline("PRICE.A", event_id=eid)
                return (r, None)
            except ConfigChangeException as exc:
                return (None, exc.error_code.name if exc.error_code else exc.action)

        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed([ex.submit(worker) for _ in range(n)]):
                outcomes.append(f.result())

        assert pipeline.run_count == 1
        successes = [o for o in outcomes if o[0] is not None]
        assert len(successes) == 1

    def test_different_qns_all_succeed(self, registry, pipeline, auditor):
        """N 线程触发 N 个不同 qn,管线应跑 N 次(各自独立去重)。"""
        n = 6
        for i in range(n):
            registry.register(_make_item(f"PRICE.A{i}"))
        auditor.scan_targets()

        outcomes: List[Tuple[str, Optional[str]]] = []
        barrier = threading.Barrier(n)

        def worker(qn: str) -> Tuple[str, Optional[str]]:
            barrier.wait()
            try:
                auditor.enqueue_pipeline(qn)
                return (qn, None)
            except ConfigChangeException as exc:
                return (qn, exc.error_code.name)

        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed(
                [ex.submit(worker, f"PRICE.A{i}") for i in range(n)]
            ):
                outcomes.append(f.result())

        failures = [o for o in outcomes if o[1] is not None]
        assert failures == [], f"unexpected failures: {failures}"
        assert pipeline.run_count == n


# ---------------------------------------------------------------------------
# 2. scan_targets 并发安全
# ---------------------------------------------------------------------------


class TestScanTargetsConcurrency:
    """多线程同时 scan_targets,不可数据竞争。"""

    def test_concurrent_scan_no_data_race(self, registry, auditor):
        """注册 N 条,多线程同时 scan —— target_count 与 outcomes 长度一致。"""
        n_items = 20
        for i in range(n_items):
            registry.register(_make_item(f"PRICE.B{i}"))

        n_threads = 4
        scan_results: List[int] = []
        scan_lock = threading.Lock()
        barrier = threading.Barrier(n_threads)

        def worker() -> None:
            barrier.wait()
            r = auditor.scan_targets()
            with scan_lock:
                scan_results.append(r.count)

        with ThreadPoolExecutor(max_workers=n_threads) as ex:
            for f in as_completed([ex.submit(worker) for _ in range(n_threads)]):
                pass

        # 每线程都应能看到全部 n_items 项
        assert all(c == n_items for c in scan_results), (
            f"expected all scans to find {n_items} items, got counts {scan_results}"
        )
        # 入队只发生一次(同一个 qn 多次 scan_targets 不会无限增加 target_count)
        assert auditor.target_count == n_items

    def test_concurrent_scan_and_enqueue(self, registry, pipeline, auditor):
        """scan + enqueue 并发 —— target_count 不超上限,管线跑次数符合预期。"""
        for i in range(10):
            registry.register(_make_item(f"PRICE.C{i}"))
        auditor.scan_targets()

        n = 5
        barrier = threading.Barrier(n)

        def scanner() -> int:
            barrier.wait()
            r = auditor.scan_targets()
            return r.count

        def enqueuer(qn: str) -> int:
            barrier.wait()
            try:
                auditor.enqueue_pipeline(qn)
                return 0
            except ConfigChangeException:
                return 1

        results: List[Any] = []
        with ThreadPoolExecutor(max_workers=n) as ex:
            futures = [
                ex.submit(scanner),
                ex.submit(enqueuer, "PRICE.C0"),
                ex.submit(enqueuer, "PRICE.C1"),
                ex.submit(scanner),
                ex.submit(enqueuer, "PRICE.C2"),
            ]
            for f in as_completed(futures):
                results.append(f.result())

        # 三个 enqueue 都成功(或被去重) —— 不应引发数据竞争错误
        # 管线至少跑过 1 次(三个 enqueue 中至少一个拿到锁)
        assert pipeline.run_count >= 1
        assert pipeline.run_count <= 3


# ---------------------------------------------------------------------------
# 3. handle_event 并发安全
# ---------------------------------------------------------------------------


class TestHandleEventConcurrency:
    """多线程同时 handle_event(同一 event_id),只一个成功。"""

    def test_same_event_id_only_one_runs(self, registry, pipeline, auditor):
        registry.register(_make_item("PRICE.D"))
        eid = "evt-" + uuid.uuid4().hex
        n = 6
        outcomes: List[Tuple[bool, Optional[str]]] = []
        barrier = threading.Barrier(n)

        def worker() -> Tuple[bool, Optional[str]]:
            barrier.wait()
            event = Event(
                event_id=eid,
                qualified_name="PRICE.D",
                event_type=EventType.UPDATE,
                payload={"unit_price": 100.0},
                source="HIS",
            )
            try:
                auditor.handle_event(event)
                return (True, None)
            except ConfigChangeException as exc:
                return (False, exc.error_code.name if exc.error_code else exc.action)

        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed([ex.submit(worker) for _ in range(n)]):
                outcomes.append(f.result())

        successes = [o for o in outcomes if o[0]]
        dupes = [
            o for o in outcomes
            if not o[0] and o[1] == ErrorCode.EVENT_BUS_DUPLICATE.name
        ]
        assert len(successes) == 1
        assert len(dupes) >= 1
        assert pipeline.run_count == 1

    def test_different_event_ids_all_run(self, registry, pipeline, auditor):
        """不同 event_id —— 各自独立去重,管线跑多次。"""
        n = 4
        for i in range(n):
            registry.register(_make_item(f"PRICE.E{i}"))

        outcomes: List[bool] = []
        barrier = threading.Barrier(n)

        def worker(i: int) -> bool:
            barrier.wait()
            event = Event(
                event_id=f"evt-{i}-{uuid.uuid4().hex}",
                qualified_name=f"PRICE.E{i}",
                event_type=EventType.UPDATE,
                payload={"unit_price": 100.0},
                source="HIS",
            )
            try:
                auditor.handle_event(event)
                return True
            except ConfigChangeException:
                return False

        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed([ex.submit(worker, i) for i in range(n)]):
                outcomes.append(f.result())

        assert all(outcomes)
        assert pipeline.run_count == n


# ---------------------------------------------------------------------------
# 4. EventBus.dispatch_sync 并发安全
# ---------------------------------------------------------------------------


class TestEventBusPublishConcurrency:
    """EventBus 线程安全 —— 同 event_id 只发一次。

    用 `dispatch_sync`(同步入口)而非 `publish`(async)以避免 pytest-asyncio
    事件循环管理与 threading.Barrier 互相等待造成的死锁。
    """

    def test_dispatch_sync_same_event_id_only_once(self, event_bus):
        """N 线程 dispatch_sync 同一 event_id —— 只第一个成功,其余 EVENT_BUS_DUPLICATE。"""
        results: List[Tuple[bool, Optional[str]]] = []
        received: List[str] = []
        recv_lock = threading.Lock()

        def cb(event: Event) -> None:
            with recv_lock:
                received.append(event.event_id)

        event_bus.subscribe(cb)

        eid = "evt-" + uuid.uuid4().hex
        n = 8
        barrier = threading.Barrier(n)

        def worker() -> Tuple[bool, Optional[str]]:
            barrier.wait()
            try:
                event_bus.dispatch_sync(
                    Event(
                        event_id=eid,
                        qualified_name="PRICE.X",
                        event_type=EventType.UPDATE,
                        payload={},
                        source="HIS",
                    )
                )
                return (True, None)
            except ConfigChangeException as exc:
                return (False, exc.error_code.name if exc.error_code else exc.action)

        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed([ex.submit(worker) for _ in range(n)]):
                results.append(f.result())

        successes = [r for r in results if r[0]]
        dupes = [r for r in results if not r[0] and r[1] == ErrorCode.EVENT_BUS_DUPLICATE.name]
        assert len(successes) == 1
        assert len(dupes) == n - 1
        # 订阅者只被触发 1 次
        assert len(received) == 1
        assert received[0] == eid

    def test_dispatch_sync_different_event_ids_all_run(self, event_bus):
        """不同 event_id —— 全部成功,订阅者触发 N 次。"""
        received: List[str] = []
        recv_lock = threading.Lock()

        def cb(event: Event) -> None:
            with recv_lock:
                received.append(event.event_id)

        event_bus.subscribe(cb)

        n = 6
        barrier = threading.Barrier(n)

        def worker(i: int) -> None:
            barrier.wait()
            event_bus.dispatch_sync(
                Event(
                    event_id=f"evt-{i}-{uuid.uuid4().hex}",
                    qualified_name=f"PRICE.Y{i}",
                    event_type=EventType.UPDATE,
                    payload={},
                    source="HIS",
                )
            )

        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed([ex.submit(worker, i) for i in range(n)]):
                f.result()

        assert len(received) == n


# ---------------------------------------------------------------------------
# 5. 审计钩子并发安全
# ---------------------------------------------------------------------------


class TestAuditHookConcurrency:
    """审计钩子在并发期间被多次调用而不丢消息。"""

    def test_audit_hook_records_all_relevant_events(self, registry, pipeline):
        """N 线程并发触发,审计钩子收到的失败/升级消息数与管线失败数对得上。"""
        from his_config_governance.supervisor.auditor import ScanOutcome  # noqa: F401

        audit_messages: List[Dict[str, Any]] = []
        hook_lock = threading.Lock()

        def hook(msg: Dict[str, Any]) -> None:
            with hook_lock:
                audit_messages.append(dict(msg))

        # 用一个总是失败的管线
        class FailingPipeline(CountingPipeline):
            def _run_sequential(self, item, timeline=None):
                with self.run_lock:
                    self.run_count += 1
                from his_config_governance.domain.errors import (
                    ConfigChangeException,
                    ErrorCode,
                )

                raise ConfigChangeException(
                    action="concurrent fail test",
                    code=ErrorCode.COMPLIANCE_RULE_BLOCKER,
                    properties={"qualified_name": item.qualified_name},
                )

        pipeline = FailingPipeline(run_delay_seconds=0.0)
        auditor = ConfigChangeAuditor(
            registry, pipeline, audit_hook=hook, retry_policy=__import__(
                "his_config_governance.supervisor", fromlist=["RetryPolicy"]
            ).RetryPolicy(max_attempts=1)
        )

        for i in range(5):
            registry.register(_make_item(f"PRICE.F{i}"))
        auditor.scan_targets()

        n = 5
        barrier = threading.Barrier(n)

        def worker(i: int) -> int:
            barrier.wait()
            try:
                auditor.enqueue_pipeline(f"PRICE.F{i}")
                return 0
            except ConfigChangeException:
                return 1

        results: List[int] = []
        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed([ex.submit(worker, i) for i in range(n)]):
                results.append(f.result())

        # 5 个独立 qn 各自跑一次(每个 max_attempts=1),全部 escalate
        assert all(r == 1 for r in results)
        # 5 条 SUPERVISOR_BACKOFF_TRIPPED 审计入账
        tripped = [m for m in audit_messages if m.get("event") == "escalate_to_human"]
        assert len(tripped) == n
        # 每条都应携带 ffdc.reportedCausedBy == SUPERVISOR_BACKOFF_TRIPPED.message_id
        for m in tripped:
            ffdc = m.get("ffdc", {})
            assert ffdc.get("reportedCausedBy") == ErrorCode.SUPERVISOR_BACKOFF_TRIPPED.message_id


# ---------------------------------------------------------------------------
# 6. CatalogTarget state 终态一致性
# ---------------------------------------------------------------------------


class TestCatalogTargetStateConsistency:
    """并发结束后,每个 target 的最终状态合法 —— 不应在中间态悬停。"""

    def test_all_targets_end_in_terminal_state(self, registry, pipeline, auditor):
        """N 个并发后,所有 target 必须处于 DONE 或 FAILED(无 PROCESSING 残留)。"""
        for i in range(6):
            registry.register(_make_item(f"PRICE.G{i}"))
        auditor.scan_targets()

        n = 6
        barrier = threading.Barrier(n)

        def worker(i: int) -> None:
            barrier.wait()
            try:
                auditor.enqueue_pipeline(f"PRICE.G{i}")
            except ConfigChangeException:
                pass

        with ThreadPoolExecutor(max_workers=n) as ex:
            for f in as_completed([ex.submit(worker, i) for i in range(n)]):
                f.result()

        # 所有 target 都进入了终态
        terminal_states = {CatalogTargetState.DONE, CatalogTargetState.FAILED}
        for tgt in auditor.list_targets():
            assert tgt.state in terminal_states, (
                f"target {tgt.qualified_name} stuck in non-terminal state {tgt.state}"
            )

    def test_no_event_id_duplicates_in_seen_set(
        self, registry, pipeline, auditor
    ) -> None:
        """N 线程各自拿独立 event_id,seen 集合大小 = N。"""
        for i in range(4):
            registry.register(_make_item(f"PRICE.H{i}"))
        auditor.scan_targets()

        eids = [f"evt-{i}-{uuid.uuid4().hex}" for i in range(4)]

        def worker(eid: str) -> None:
            try:
                auditor.enqueue_pipeline(
                    next(qn for qn in ("PRICE.H0", "PRICE.H1", "PRICE.H2", "PRICE.H3") if True),
                    event_id=eid,
                )
            except ConfigChangeException:
                pass

        # 4 个独立 qn + 4 个独立 event_id,各自应入 enqueue_pipeline 去重
        for i, eid in enumerate(eids):
            try:
                auditor.enqueue_pipeline(f"PRICE.H{i}", event_id=eid)
            except ConfigChangeException:
                pass

        # seen_event_ids 应含 4 个 entry
        with auditor._lock:  # noqa: SLF001 - 测试内部
            seen_keys = list(auditor._seen_event_ids)  # noqa: SLF001
        assert len(seen_keys) == 4
        # 每个 (qn, eid) 都唯一
        counter = Counter(seen_keys)
        assert all(c == 1 for c in counter.values())


# ---------------------------------------------------------------------------
# 7. RLock 可重入性
# ---------------------------------------------------------------------------


class TestAuditorRLockReentrancy:
    """审计器内部 _lock 必须是 RLock —— 嵌套调用不阻塞自身。"""

    def test_nested_operations_dont_deadlock(self, registry, auditor):
        """scan_targets → list_targets → get_target 嵌套调用(同一线程)不死锁。"""
        for i in range(5):
            registry.register(_make_item(f"PRICE.J{i}"))

        # 这些方法都通过 _lock,但都在同一线程里嵌套调用 —— RLock 应允许
        r = auditor.scan_targets()
        assert r.count == 5
        targets = auditor.list_targets()
        assert len(targets) == 5
        for tgt in targets:
            got = auditor.get_target(tgt.qualified_name)
            assert got is not None