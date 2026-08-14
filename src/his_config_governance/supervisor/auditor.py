"""`ConfigChangeAuditor` —— 周期监督器。

## 设计要点

- **scan_targets()**: 扫描注册表,返回新增 / 变更 / 撤回的 qualified_name 列
  表;同时把发现的对象实例化为 `CatalogTarget` 写入监督器内部队列。
- **enqueue_pipeline(target)**: 把目标交给 ConfigChangePipeline.run();触发
  `PipelineRunResult`。
- **dedupe_by_qualified_name()**: 同 `qualified_name` 已 PROCESSING / DONE
  不重复触发;同 `(qualified_name, event_id)` 多次 enqueue 只跑一次。
- **retry_with_backoff()**: 包装 Task 7 重试策略;失败 N 次后调用
  `escalate_to_human()`。
- **escalate_to_human()**: 标记 FAILED + 写 FFDC(ErrorCode.SUPERVISOR_BACKOFF_TRIPPED);
  等待 CLI 介入(Task 23 的 retry/skip 子命令)。

## 与 `CatalogTarget` 关系

`CatalogTarget` 是监督器内部队列对象,表达"监督器看待待处理项"的状态机
(QUEUED / PROCESSING / DONE / FAILED)。`CatalogTarget` 与 `ConfigState`
(配置本身的合规 / 影响 / 确认 / 回写)是两条独立的状态机。

## 持久化钩子

`CatalogTarget` 当前在内存;Task 11 SQLAlchemy 落地后,`register` 时
`store.persist(target)` 写盘;`scan_targets()` 启动时从 store 加载。

## 测试覆盖(见 tests/test_supervisor.py)

- 周期触发 + 事件触发两路并存
- 同 qualified_name 在 PROCESSING / DONE 不重复起
- 同 `(qualified_name, event_id)` 多次 enqueue 只跑一次
- 重试 N 次后 escalate_to_human 把状态置 FAILED
- 撤回识别:REVOKE 事件触发 CatalogTarget 走"撤回"路径
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import ConfigState, advance
from his_config_governance.pipeline.pipeline_connector import (
    ConfigChangePipeline,
    PipelineRunResult,
)
from his_config_governance.registry.catalog_target import (
    CatalogTarget,
    CatalogTargetState,
)
from his_config_governance.registry.item_registry import ItemRegistry
from his_config_governance.supervisor.event_bus import Event, EventBus, EventType
from his_config_governance.supervisor.retry import (
    EscalationOutcome,
    RetryPolicy,
    apply_escalation,
    backoff_delay,
    retry_with_backoff,
)

_LOGGER = logging.getLogger(__name__)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class ScanOutcome:
    """单条扫描结果。"""

    qualified_name: str
    kind: HisConfigItemKind
    event_type: EventType
    source: str
    payload: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ScanReport:
    """`scan_targets()` 返回的扫描报告。

    Attributes:
        outcomes: 本次扫描发现的处理项(含 CREATE / UPDATE / REVOKE)。
        scanned_at: 扫描时间(UTC ISO 8601)。
        total_scanned: 扫描条数(注册表总 size)。
    """

    outcomes: List[ScanOutcome]
    scanned_at: str
    total_scanned: int

    @property
    def count(self) -> int:
        return len(self.outcomes)

    def by_kind(self, kind: HisConfigItemKind) -> List[ScanOutcome]:
        return [o for o in self.outcomes if o.kind == kind]


class ConfigChangeAuditor:
    """周期监督器 —— 触发 ConfigChangePipeline 的源头。

    ## 触发源

    - **周期触发**:`scan_targets()` 跑一轮;返回 ScanReport 后由调度器循环调用。
    - **事件触发**: `EventBus.subscribe()` 注册回调,事件到达后调用
      `handle_event(event)` 触发管线。

    ## 去重规则

    - 同 `qualified_name` 在 PROCESSING 状态不重复起。
    - 同 `(qualified_name, event_id)` 已 DONE 不重复起。
    - 撤回事件(REVOKE)走 `handle_revoke()`,不进入管线;仅置状态为
      CatalogTargetState.DONE 并标 `note='revoked'`。

    ## 重试退避

    `run_pipeline()` 内部走 `retry_with_backoff()` —— 失败 N 次后
    `escalate_to_human()` 把 CatalogTarget 置 FAILED,审计链写
    `ErrorCode.SUPERVISOR_BACKOFF_TRIPPED`。
    """

    def __init__(
        self,
        registry: ItemRegistry,
        pipeline: ConfigChangePipeline,
        event_bus: Optional[EventBus] = None,
        retry_policy: Optional[RetryPolicy] = None,
        audit_hook: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        if not isinstance(registry, ItemRegistry):
            raise ConfigChangeException(
                action="ConfigChangeAuditor.__init__",
                code=ErrorCode.INTERNAL_ERROR,
                properties={
                    "reason": "registry_must_be_ItemRegistry",
                    "got_type": type(registry).__name__,
                },
            )
        if not isinstance(pipeline, ConfigChangePipeline):
            raise ConfigChangeException(
                action="ConfigChangeAuditor.__init__",
                code=ErrorCode.INTERNAL_ERROR,
                properties={
                    "reason": "pipeline_must_be_ConfigChangePipeline",
                    "got_type": type(pipeline).__name__,
                },
            )

        self._registry = registry
        self._pipeline = pipeline
        self._event_bus = event_bus or EventBus()
        self._retry_policy = retry_policy or RetryPolicy()
        self._audit_hook = audit_hook

        # 监督器内部队列 + 去重索引
        self._targets: Dict[str, CatalogTarget] = {}
        self._seen_event_ids: Set[str] = set()  # (qn, event_id) 去重
        self._lock = threading.RLock()
        self._last_scan_at: Optional[str] = None
        self._sub_id: Optional[str] = None

        # 确保管线已 start —— run() 内部 _ensure_started() 强制要求
        try:
            if not getattr(pipeline, "_started", False):
                pipeline.start()
        except ConfigChangeException:
            raise
        except Exception as exc:  # pragma: no cover - 兜底
            raise ConfigChangeException(
                action="ConfigChangeAuditor start pipeline",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"pipeline": pipeline.name},
                caused_by=exc,
            ) from exc

        # 自动订阅事件总线
        self._sub_id = self._event_bus.subscribe(self._on_event)

    # ---- 公开属性 ----

    @property
    def registry(self) -> ItemRegistry:
        return self._registry

    @property
    def pipeline(self) -> ConfigChangePipeline:
        return self._pipeline

    @property
    def event_bus(self) -> EventBus:
        return self._event_bus

    @property
    def last_scan_at(self) -> Optional[str]:
        return self._last_scan_at

    @property
    def target_count(self) -> int:
        with self._lock:
            return len(self._targets)

    # ---- 扫描入口 ----

    def scan_targets(self) -> ScanReport:
        """扫描注册表,生成 ScanReport;同时把发现项入队为 CatalogTarget。

        行为:
        - 遍历 registry.list_all();每条作为 CREATE / UPDATE 候选。
        - 已存在于队列的 `qualified_name` 且状态为 DONE 的,在新一轮
          `qualified_name` 仍 DRAFT 时重新入队(本轮内"再触发"场景)。
        - REVOKE 由 `handle_event(REVOKE)` 处理,不进入此函数。

        Returns:
            ScanReport: 含 outcomes + 扫描时间戳 + 扫描总数。
        """
        with self._lock:
            items = self._registry.list_all()
            scanned_at = _utcnow().isoformat()
            outcomes: List[ScanOutcome] = []

            for item in items:
                # 只处理 DRAFT 状态的 ConfigItem —— 其它状态由管线推进
                if item.state.value != "DRAFT":
                    continue
                # 去重:已在 PROCESSING 不再触发
                existing = self._targets.get(item.qualified_name)
                if existing is not None:
                    if existing.state == CatalogTargetState.PROCESSING:
                        continue
                    if existing.state == CatalogTargetState.DONE:
                        # 已是终态,新一轮 DRAFT —— 允许重新入队
                        pass

                # 新入队或重入队
                target = self._ensure_target(item.qualified_name)
                outcomes.append(
                    ScanOutcome(
                        qualified_name=item.qualified_name,
                        kind=item.kind,
                        event_type=EventType.UPDATE,
                        source="HIS",
                        payload=dict(item.payload),
                    )
                )

            self._last_scan_at = scanned_at
            report = ScanReport(
                outcomes=outcomes,
                scanned_at=scanned_at,
                total_scanned=len(items),
            )
        _LOGGER.info(
            "auditor scan: total=%d, outcomes=%d", len(items), len(outcomes)
        )
        return report

    # ---- 入队 / 触发管线 ----

    def enqueue_pipeline(
        self,
        qualified_name: str,
        *,
        event_id: Optional[str] = None,
    ) -> PipelineRunResult:
        """把一条 `qualified_name` 交给 ConfigChangePipeline.run()。

        Args:
            qualified_name: ConfigItem.qualified_name。
            event_id: 事件 id(若有);同 (qn, event_id) 多次入队只跑一次。

        Returns:
            PipelineRunResult —— 管线执行结果。

        Raises:
            ConfigChangeException: 同 qualified_name 在 PROCESSING 抛
                SUPERVISOR_DEDUPE_NOT_RUN / 同 (qn, event_id) 已存在抛
                EVENT_BUS_DUPLICATE / 重试耗尽抛 SUPERVISOR_BACKOFF_TRIPPED。
        """
        with self._lock:
            # enqueue 自身的去重 key 用 (qn, event_id) —— 与 handle_event 的
            # event_id 单层去重分离,避免两层互相看到。
            enqueue_key = (qualified_name, event_id or "")
            if event_id and enqueue_key in self._seen_event_ids:
                # Task 28: 指标累加 —— 事件去重计数(+1)
                try:
                    from his_config_governance.observability.metrics import (
                        inc_events_deduplicated,
                    )
                    inc_events_deduplicated()
                except Exception:  # pragma: no cover - 指标失败不影响主路径
                    pass
                raise ConfigChangeException(
                    action="enqueue_pipeline dedupe",
                    code=ErrorCode.EVENT_BUS_DUPLICATE,
                    properties={
                        "qualified_name": qualified_name,
                        "event_id": event_id,
                    },
                )

            target = self._ensure_target(qualified_name)
            if target.state == CatalogTargetState.PROCESSING:
                raise ConfigChangeException(
                    action="enqueue_pipeline dedupe",
                    code=ErrorCode.SUPERVISOR_DEDUPE_NOT_RUN,
                    properties={
                        "qualified_name": qualified_name,
                        "current_state": target.state.value,
                    },
                )
            # 标记 PROCESSING
            target.transition(
                CatalogTargetState.PROCESSING,
                note=f"event_id={event_id or '<none>'}",
            )
            if event_id:
                self._seen_event_ids.add(enqueue_key)

        # 真实管线触发在锁外(避免长事务阻塞监督器)
        try:
            # 确保管线已 start —— 若中途换过 pipeline,新 pipeline 需要 start
            if not getattr(self._pipeline, "_started", False):
                try:
                    self._pipeline.start()
                except ConfigChangeException:
                    raise
                except Exception as exc:  # pragma: no cover
                    raise ConfigChangeException(
                        action="pipeline start before enqueue",
                        code=ErrorCode.INTERNAL_ERROR,
                        properties={"pipeline": self._pipeline.name},
                        caused_by=exc,
                    ) from exc

            item = self._registry.lookup(qualified_name)
            if item is None:
                raise ConfigChangeException(
                    action="enqueue_pipeline",
                    code=ErrorCode.MISSING_QUALIFIED_NAME,
                    properties={"qualified_name": qualified_name},
                )

            def _run_once() -> PipelineRunResult:
                # 注意:ConfigChangePipeline.run() **不**抛异常 —— 它把 FFDC
                # 装进 PipelineRunResult.ffdc 然后返回;这里再判定"成功/失败"
                return self._pipeline.run(item)

            def _is_success(result: PipelineRunResult) -> bool:
                return result.ffdc is None

            result = self._retry_run_with_ffdc_check(
                _run_once, _is_success, qualified_name
            )
        except ConfigChangeException as exc:
            # 失败 N 次后 SUPERVISOR_BACKOFF_TRIPPED —— escalate
            with self._lock:
                self._escalate_to_human(qualified_name, exc)
            raise
        except Exception as exc:
            with self._lock:
                self._escalate_to_human(
                    qualified_name,
                    ConfigChangeException(
                        action="pipeline run uncaught exception",
                        code=ErrorCode.INTERNAL_ERROR,
                        properties={"qualified_name": qualified_name},
                        caused_by=exc,
                    ),
                )
            raise ConfigChangeException(
                action="enqueue_pipeline",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"qualified_name": qualified_name},
                caused_by=exc,
            ) from exc

        # 成功 —— 收尾
        with self._lock:
            tgt = self._targets.get(qualified_name)
            if tgt is not None:
                tgt.transition(
                    CatalogTargetState.DONE,
                    note=f"final_state={result.item.state.value}",
                )
        # Task 28: 指标累加 —— 管线跑完一次(+1,无论成功失败 FFDC 都算)
        try:
            from his_config_governance.observability.metrics import inc_pipeline_runs

            inc_pipeline_runs()
        except Exception:  # pragma: no cover - 指标失败不影响主路径
            pass
        return result

    # ---- 事件处理 ----

    def handle_event(self, event: Event) -> PipelineRunResult:
        """处理一条事件;CREATE / UPDATE 触发管线;REVOKE 走撤回路径。

        去重:同 `event_id` 多次 handle_event 直接抛 EVENT_BUS_DUPLICATE;
        `enqueue_pipeline` 用独立的 (qn, event_id) 去重 —— 两层互不干扰。

        Args:
            event: 事件总线投递的事件。

        Returns:
            PipelineRunResult;REVOKE 时返回一个"模拟"结果(final_state=REVOKED)。
        """
        with self._lock:
            # handle_event 自身去重 —— 用纯 event_id 作为 key(便于跨 qn 也识别同一事件)
            event_key = ("__event__", event.event_id)
            if event_key in self._seen_event_ids:
                # Task 28: 指标累加 —— 事件去重计数(+1)
                try:
                    from his_config_governance.observability.metrics import (
                        inc_events_deduplicated,
                    )
                    inc_events_deduplicated()
                except Exception:  # pragma: no cover - 指标失败不影响主路径
                    pass
                raise ConfigChangeException(
                    action="handle_event dedupe",
                    code=ErrorCode.EVENT_BUS_DUPLICATE,
                    properties={
                        "qualified_name": event.qualified_name,
                        "event_id": event.event_id,
                    },
                )
            target = self._ensure_target(event.qualified_name)
            self._seen_event_ids.add(event_key)

        if event.event_type == EventType.REVOKE:
            return self._handle_revoke(event, target)

        # CREATE / UPDATE —— 走 enqueue_pipeline(它有独立的 enqueue_key 去重)
        try:
            return self.enqueue_pipeline(
                event.qualified_name, event_id=event.event_id
            )
        except ConfigChangeException as exc:
            # 重试耗尽 —— 状态已被 escalate_to_human 推到 FAILED
            raise exc

    # ---- 辅助 ----

    def get_target(self, qualified_name: str) -> Optional[CatalogTarget]:
        with self._lock:
            return self._targets.get(qualified_name)

    def list_targets(
        self, *, state: Optional[CatalogTargetState] = None
    ) -> List[CatalogTarget]:
        with self._lock:
            if state is None:
                return sorted(
                    self._targets.values(),
                    key=lambda t: t.qualified_name,
                )
            return sorted(
                (
                    t
                    for t in self._targets.values()
                    if t.state == state
                ),
                key=lambda t: t.qualified_name,
            )

    def reset_for_retry(self, qualified_name: str) -> bool:
        """把一条 FAILED 的 target 重置回 QUEUED,等待 CLI retry。

        Returns:
            是否成功重置(qualified_name 存在 + 当前状态为 FAILED)。
        """
        with self._lock:
            tgt = self._targets.get(qualified_name)
            if tgt is None or tgt.state != CatalogTargetState.FAILED:
                return False
            tgt.transition(CatalogTargetState.QUEUED, note="manual retry via CLI")
            tgt.retry_count = 0  # 重置计数
            return True

    def apply_human_escalation(
        self,
        qualified_name: str,
        exc: ConfigChangeException,
    ) -> EscalationOutcome:
        """把 ConfigItem.state 推到 AWAITING_HUMAN_RETRY —— Task 23 升级态主入口。

        适用场景:重试耗尽(监督器 `_retry_run_with_ffdc_check` 超限)或人工主动
        把"卡住"的项标记为待人工介入。

        行为:
        1. ConfigItem.state: 当前态 → AWAITING_HUMAN_RETRY(通过 state_machine.advance)
        2. CatalogTarget.state: 当前态 → FAILED(若无 CatalogTarget 则新建一个)
        3. 写 SUPERVISOR_BACKOFF_TRIPPED 审计(含 properties.qualified_name /
           previous_state / new_state / reason)

        Args:
            qualified_name: ConfigItem.qualified_name。
            exc: 触发升级的异常(供 reason 字段)。

        Returns:
            EscalationOutcome: 升级结果。

        Raises:
            ConfigChangeException: ConfigItem 不存在 / 非法跃迁 / 写审计失败。
        """
        with self._lock:
            item = self._registry.lookup(qualified_name)
            if item is None:
                raise ConfigChangeException(
                    action="apply_human_escalation",
                    code=ErrorCode.MISSING_QUALIFIED_NAME,
                    properties={"qualified_name": qualified_name},
                )

            # 1. 推 ConfigItem.state 到 AWAITING_HUMAN_RETRY
            outcome = apply_escalation(item, exc)
            self._registry.register(outcome.item)

            # 2. 确保 CatalogTarget 存在;然后标 FAILED
            tgt = self._ensure_target(qualified_name)
            tgt.mark_failed(note=f"escalated: {exc.to_json()}")

        # 3. 写 SUPERVISOR_BACKOFF_TRIPPED 审计
        try:
            from his_config_governance.audit.audit_log import write_audit

            write_audit(
                message_id=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED.message_id,
                qualified_name=qualified_name,
                properties={
                    "previous_state": outcome.previous_state.value,
                    "new_state": outcome.item.state.value,
                    "reason": outcome.reason,
                    "upgraded_at": outcome.upgraded_at,
                },
            )
        except Exception as audit_exc:  # pragma: no cover - 兜底
            _LOGGER.warning(
                "failed to write SUPERVISOR_BACKOFF_TRIPPED audit for %s: %s",
                qualified_name,
                audit_exc,
            )

        # 4. 触发 audit_hook(向后兼容 Task 7 已有测试)
        if self._audit_hook is not None:
            try:
                self._audit_hook(
                    {
                        "event": "escalate_to_human",
                        "qualified_name": qualified_name,
                        "ffdc": exc.to_ffdc_dict(),
                        "previous_state": outcome.previous_state.value,
                        "new_state": outcome.item.state.value,
                    }
                )
            except Exception:  # pragma: no cover
                pass

        _LOGGER.warning(
            "supervisor escalated to human for %s: %s -> %s",
            qualified_name,
            outcome.previous_state.value,
            outcome.item.state.value,
        )
        return outcome

    def human_retry(
        self, qualified_name: str
    ) -> Optional[PipelineRunResult]:
        """人工介入:把 ConfigItem 从 AWAITING_HUMAN_RETRY 推回 DRAFT 并重跑管线。

        对应 CLI `his-cg retry <qn>`:
        1. ConfigItem.state: AWAITING_HUMAN_RETRY → DRAFT
        2. CatalogTarget.state: FAILED → QUEUED(retry_count = 0)
        3. 调 enqueue_pipeline 重新跑五段管线
        4. 写回 result.item 到 registry(后续 review 看到最新状态)

        Args:
            qualified_name: ConfigItem.qualified_name。

        Returns:
            重新跑完管线的 PipelineRunResult;ConfigItem 不存在或状态非
            AWAITING_HUMAN_RETRY 时返回 None。

        Raises:
            ConfigChangeException: 状态非法跃迁 / 重试再次失败。
        """
        with self._lock:
            item = self._registry.lookup(qualified_name)
            if item is None:
                return None
            if item.state != ConfigState.AWAITING_HUMAN_RETRY:
                return None

            # 推回 DRAFT
            new_state = advance(item.state, ConfigState.DRAFT)
            new_item = item.with_state(new_state)
            self._registry.register(new_item)

            # 重置 CatalogTarget(若有)
            tgt = self._targets.get(qualified_name)
            if tgt is not None and tgt.state == CatalogTargetState.FAILED:
                tgt.transition(
                    CatalogTargetState.QUEUED, note="human retry via CLI"
                )
                tgt.retry_count = 0

        # 触发管线(锁外)
        result = self.enqueue_pipeline(qualified_name, event_id=None)
        if result is not None:
            # 关键:把管线跑完的最新 item 写回注册中心 —— 后续 review/retry 才看得到
            self._registry.register(result.item)
        return result

    def human_skip(
        self, qualified_name: str, *, user: Optional[str] = None
    ) -> Optional[ConfigItem]:
        """人工介入:把 ConfigItem 从 AWAITING_HUMAN_RETRY 推到 REVOKED。

        对应 CLI `his-cg skip <qn>`:
        1. ConfigItem.state: AWAITING_HUMAN_RETRY → REVOKED
        2. CatalogTarget.state: FAILED → QUEUED(允许后续被新事件覆盖)

        Args:
            qualified_name: ConfigItem.qualified_name。
            user: 跳过的操作者标识(写入审计 properties)。

        Returns:
            推进后的 ConfigItem;ConfigItem 不存在或状态非 AWAITING_HUMAN_RETRY
            时返回 None。

        Raises:
            ConfigChangeException: 状态非法跃迁 / 写审计失败。
        """
        with self._lock:
            item = self._registry.lookup(qualified_name)
            if item is None:
                return None
            if item.state != ConfigState.AWAITING_HUMAN_RETRY:
                return None

            new_state = advance(item.state, ConfigState.REVOKED)
            new_item = item.with_state(new_state)
            self._registry.register(new_item)

            # 重置 CatalogTarget
            tgt = self._targets.get(qualified_name)
            if tgt is not None and tgt.state == CatalogTargetState.FAILED:
                tgt.transition(
                    CatalogTargetState.QUEUED, note="human skip via CLI"
                )

        # 写 HIS-CC-7002 审计(SUPERVISOR_BACKOFF_TRIPPED,带 user 标识)
        try:
            from his_config_governance.audit.audit_log import write_audit

            write_audit(
                message_id=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED.message_id,
                qualified_name=qualified_name,
                properties={
                    "previous_state": ConfigState.AWAITING_HUMAN_RETRY.value,
                    "new_state": new_state.value,
                    "action": "human_skip",
                    "user": user or "<unknown>",
                },
            )
        except Exception as audit_exc:  # pragma: no cover - 兜底
            _LOGGER.warning(
                "failed to write human_skip audit for %s: %s",
                qualified_name,
                audit_exc,
            )

        return new_item

    def shutdown(self) -> None:
        """退订事件总线;释放监督器内部状态。幂等。"""
        with self._lock:
            if self._sub_id is not None:
                self._event_bus.unsubscribe(self._sub_id)
                self._sub_id = None
            self._targets.clear()
            self._seen_event_ids.clear()

    # ---- 内部 ----

    def _retry_run_with_ffdc_check(
        self,
        func: Callable[[], PipelineRunResult],
        is_success: Callable[[PipelineRunResult], bool],
        qualified_name: str,
    ) -> PipelineRunResult:
        """对 `func()` 的结果做"成功判定";失败按 RetryPolicy 重试。

        ConfigChangePipeline.run() 不会抛 ConfigChangeException —— 它把 FFDC
        装进 `PipelineRunResult.ffdc` 后返回。本方法把 result 的 ffdc 还原为
        ConfigChangeException(便于 `retry_with_backoff` 重试)。

        Returns:
            成功时的 PipelineRunResult(ffdc is None)。

        Raises:
            ConfigChangeException(SUPERVISOR_BACKOFF_TRIPPED):超过 max_attempts。
        """
        import time as _time

        last_exc: Optional[BaseException] = None
        for attempt_idx in range(self._retry_policy.max_attempts):
            try:
                result = func()
            except BaseException as exc:  # noqa: BLE001
                # 真抛错(非 FFDC)
                last_exc = exc
                self._on_pipeline_failure(qualified_name, attempt_idx, exc)
                if attempt_idx + 1 < self._retry_policy.max_attempts:
                    _time.sleep(backoff_delay(attempt_idx, self._retry_policy))
                continue

            if is_success(result):
                return result

            # FFDC 失败 —— 还原为 ConfigChangeException 供 retry 框架识别
            ffdc = result.ffdc or {}
            last_exc = ConfigChangeException(
                action=ffdc.get("reportedActionDescription", "pipeline returned FFDC"),
                code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
                properties={
                    "qualified_name": qualified_name,
                    "attempt": attempt_idx,
                    "reported_caused_by": ffdc.get("reportedCausedBy"),
                    "ffdc": ffdc,
                },
            )
            self._on_pipeline_failure(qualified_name, attempt_idx, last_exc)
            if attempt_idx + 1 < self._retry_policy.max_attempts:
                _time.sleep(backoff_delay(attempt_idx, self._retry_policy))

        # 超过重试 —— 抛 SUPERVISOR_BACKOFF_TRIPPED
        if last_exc is None:
            last_exc = RuntimeError("pipeline run produced no result")
        raise ConfigChangeException(
            action="retry_with_backoff exhausted",
            code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
            properties={
                "qualified_name": qualified_name,
                "max_attempts": self._retry_policy.max_attempts,
            },
            caused_by=last_exc,
        )

    # ---- 内部 ----

    def _ensure_target(self, qualified_name: str) -> CatalogTarget:
        """获取或创建 CatalogTarget;同 qualified_name 复用。"""
        tgt = self._targets.get(qualified_name)
        if tgt is not None:
            return tgt
        tgt = CatalogTarget(qualified_name=qualified_name)
        self._targets[qualified_name] = tgt
        return tgt

    def _on_event(self, event: Event) -> None:
        """事件总线订阅者回调(异步签名但本方法同步;异常不抛)。

        Task 22:写 EVENT_RECEIVED 审计(HIS-CC-7104),把 `source` /
        `event_type` / `qualified_name` 写入 properties —— 满足
        "FFDC 写盘含 source 字段" 的验收点。
        """
        # 1) 写 EVENT_RECEIVED 审计(捕获 source 与事件元数据)
        self._write_event_received_audit(event)

        # 2) 转交 handle_event(包含去重 + 触发管线)
        try:
            self.handle_event(event)
        except ConfigChangeException as exc:
            # handle_event 抛 EVENT_BUS_DUPLICATE 是去重约定 —— 写 EVENT_DEDUP 审计
            if exc.message_id == ErrorCode.EVENT_BUS_DUPLICATE.message_id:
                self._write_event_dedup_audit(event, exc)
            _LOGGER.warning(
                "event handler raised for %s/%s: %s",
                event.qualified_name,
                event.event_id,
                exc.to_json(),
            )
        except Exception as exc:  # pragma: no cover - 兜底
            _LOGGER.error(
                "event handler uncaught error for %s/%s: %s",
                event.qualified_name,
                event.event_id,
                exc,
            )

    @staticmethod
    def _write_event_received_audit(event: Event) -> None:
        """写 EVENT_RECEIVED 审计 —— properties 包含 source / event_type。

        失败不抛异常(审计 hook 失败仅记日志,避免污染主路径)。
        """
        try:
            # 延迟导入 —— 避免 supervisor 与 audit 模块循环 import
            from his_config_governance.audit.audit_log import write_audit

            write_audit(
                message_id="HIS-CC-7104",
                qualified_name=event.qualified_name,
                properties={
                    "event_id": event.event_id,
                    "event_type": event.event_type.value,
                    "source": event.source,
                    "occurred_at": event.occurred_at,
                },
            )
        except Exception as exc:  # pragma: no cover - 兜底
            _LOGGER.warning(
                "failed to write EVENT_RECEIVED audit for %s/%s: %s",
                event.qualified_name,
                event.event_id,
                exc,
            )

    @staticmethod
    def _write_event_dedup_audit(
        event: Event, exc: ConfigChangeException
    ) -> None:
        """写 EVENT_DEDUP 审计(HIS-CC-7105)—— 同 event_id 多次 publish。"""
        try:
            from his_config_governance.audit.audit_log import write_audit

            write_audit(
                message_id="HIS-CC-7105",
                qualified_name=event.qualified_name,
                properties={
                    "event_id": event.event_id,
                    "source": event.source,
                    "dedupe_reason": "event_id_already_seen",
                    "ffdc_message_id": exc.message_id,
                },
            )
        except Exception as audit_exc:  # pragma: no cover - 兜底
            _LOGGER.warning(
                "failed to write EVENT_DEDUP audit for %s/%s: %s",
                event.qualified_name,
                event.event_id,
                audit_exc,
            )

    def _handle_revoke(
        self, event: Event, target: CatalogTarget
    ) -> PipelineRunResult:
        """REVOKE 事件 —— 不进管线,直接把 CatalogTarget 走 DONE 路径。"""
        item = self._registry.lookup(event.qualified_name) or ConfigItem(
            qualified_name=event.qualified_name,
            kind=HisConfigItemKind.PRICE,  # 仅占位;REVOKE 不消费 kind
            state=self._state_at_creation(),
            payload=event.payload,
        )
        target.transition(CatalogTargetState.DONE, note="revoked by event")
        return PipelineRunResult(
            item=item,
            stage_outcomes={"revoke": {"event_id": event.event_id, "source": event.source}},
            ffdc=None,
            state_timeline=[item.state.value, "REVOKED"],
        )

    @staticmethod
    def _state_at_creation() -> Any:
        from his_config_governance.domain.state_machine import ConfigState

        return ConfigState.DRAFT

    def _on_pipeline_failure(
        self, qualified_name: str, attempt: int, exc: BaseException
    ) -> None:
        """管线单次失败的回调 —— 写审计;**不**改 CatalogTarget 状态。

        状态由外层 `_retry_run_with_ffdc_check` / `_escalate_to_human` 推进:
        - 重试中:target 保持 PROCESSING(internal loop 不切状态)。
        - 失败耗尽:escalate_to_human 把 target 推到 FAILED。
        """
        if self._audit_hook is not None:
            try:
                self._audit_hook(
                    {
                        "event": "pipeline_failure",
                        "qualified_name": qualified_name,
                        "attempt": attempt,
                        "ffdc": (
                            exc.to_ffdc_dict()
                            if isinstance(exc, ConfigChangeException)
                            else {"raw": str(exc)}
                        ),
                    }
                )
            except Exception:  # pragma: no cover
                pass

    def _escalate_to_human(
        self, qualified_name: str, exc: ConfigChangeException
    ) -> None:
        """重试耗尽 —— 委托给 `apply_human_escalation`(Task 23 统一升级入口)。

        该方法保留仅为兼容 Task 7 已有的内部调用;新代码应直接使用
        `apply_human_escalation()`。
        """
        try:
            self.apply_human_escalation(qualified_name, exc)
        except Exception as inner_exc:  # pragma: no cover - 兜底
            _LOGGER.warning(
                "apply_human_escalation failed for %s: %s",
                qualified_name,
                inner_exc,
            )


__all__ = [
    "ConfigChangeAuditor",
    "ScanReport",
    "ScanOutcome",
]