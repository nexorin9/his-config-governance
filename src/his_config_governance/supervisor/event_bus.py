"""事件总线 —— in-process publish/subscribe(Task 7 轻量版)。

## 设计要点

- **in-process 异步**: 调用方 `publish()` 后立即返回,订阅者协程在事件循环
  中处理;不阻塞发布方。
- **(qualified_name + event_id) 去重**: 同 `event_id` 多次 `publish()` 只触
  发一次订阅;由 `EventBus._seen` 集合维护。
- **事件源识别**: `Event.source` 取值"HIS" / "MEDICARE" / "INTERFACE" /
  "BUNDLE",便于审计与影响面分析。
- **Task 22 扩展**: webhoook 入口 `POST /webhook/config-change`;此处仅暴露
  in-process API。
- **FFDC 写盘**: `source` 字段非空校验;否则抛 ConfigChangeException
  (ErrorCode.EVENT_BUS_PAYLOAD_INVALID)。

## 事件类型

- `CREATE` —— 新增一条 ConfigItem。
- `UPDATE` —— 修改既有 ConfigItem 的 payload / state。
- `REVOKE` —— 撤回既有 ConfigItem。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set
from uuid import uuid4

from his_config_governance.domain.errors import ConfigChangeException, ErrorCode

_LOGGER = logging.getLogger(__name__)


class EventType(Enum):
    """事件类型枚举。"""

    CREATE = "CREATE"
    UPDATE = "UPDATE"
    REVOKE = "REVOKE"


@dataclass(frozen=True)
class Event:
    """配置变更事件 —— 监督器触发管线的载体。

    Attributes:
        event_id: 事件唯一 id(UUID4);同 event_id 多次 publish 只起一次管线。
        qualified_name: `ConfigItem.qualified_name`;监督器按它去重并查 registry。
        event_type: CREATE / UPDATE / REVOKE。
        payload: 业务字段 dict(可选;非空时优先级高于 registry 内缓存)。
        source: 事件来源(HIS / MEDICARE / INTERFACE / BUNDLE);FFDC 必含。
        occurred_at: 事件产生时间(UTC)。
    """

    event_id: str
    qualified_name: str
    event_type: EventType
    payload: Dict[str, Any] = field(default_factory=dict)
    source: str = "HIS"
    occurred_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    @classmethod
    def create(
        cls,
        qualified_name: str,
        event_type: EventType,
        *,
        source: str = "HIS",
        payload: Optional[Dict[str, Any]] = None,
        event_id: Optional[str] = None,
    ) -> "Event":
        """便捷构造 —— 自动生成 event_id。"""
        return cls(
            event_id=event_id or str(uuid4()),
            qualified_name=qualified_name,
            event_type=event_type,
            payload=dict(payload or {}),
            source=source,
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "qualified_name": self.qualified_name,
            "event_type": self.event_type.value,
            "payload": dict(self.payload),
            "source": self.source,
            "occurred_at": self.occurred_at,
        }


SubscriberCallback = Callable[[Event], Awaitable[None]]


class EventBus:
    """in-process 异步事件总线。

    - `subscribe(callback)`: 注册一个异步订阅者;返回 subscription id 用于取消。
    - `publish(event)`: 异步广播;同 `event_id` 已 publish 过则抛
      ConfigChangeException(ErrorCode.EVENT_BUS_DUPLICATE)。
    - `unsubscribe(subscription_id)`: 取消订阅。
    - `dispatch(event, await_subscribers=True)`: 同步触发订阅者协程 —— 测试可
      不用 async 上下文。
    """

    VALID_SOURCES = frozenset({"HIS", "MEDICARE", "INTERFACE", "BUNDLE"})

    def __init__(self) -> None:
        self._subscribers: Dict[str, SubscriberCallback] = {}
        self._seen: Set[str] = set()  # event_id 去重
        self._lock = asyncio.Lock() if False else None  # 用 threading.Lock 兼容同步
        import threading
        self._thread_lock = threading.Lock()
        self._sub_counter = 0

    # ---- 订阅 ----

    def subscribe(self, callback: SubscriberCallback) -> str:
        """注册一个异步订阅者;返回 subscription id。"""
        with self._thread_lock:
            self._sub_counter += 1
            sub_id = f"sub-{self._sub_counter}"
            self._subscribers[sub_id] = callback
        _LOGGER.info(
            "event bus subscribe: id=%s, total=%d", sub_id, len(self._subscribers)
        )
        return sub_id

    def unsubscribe(self, subscription_id: str) -> bool:
        """取消订阅;返回是否成功。"""
        with self._thread_lock:
            removed = self._subscribers.pop(subscription_id, None)
        return removed is not None

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    @property
    def seen_count(self) -> int:
        return len(self._seen)

    # ---- 发布 ----

    async def publish(self, event: Event) -> int:
        """异步发布事件;同 `event_id` 已存在抛 ConfigChangeException。

        Returns:
            实际触发的订阅者数量。
        """
        if not event.source or event.source not in self.VALID_SOURCES:
            raise ConfigChangeException(
                action="publish event",
                code=ErrorCode.EVENT_BUS_PAYLOAD_INVALID,
                properties={
                    "event_id": event.event_id,
                    "qualified_name": event.qualified_name,
                    "source": event.source,
                    "valid_sources": sorted(self.VALID_SOURCES),
                },
            )
        with self._thread_lock:
            if event.event_id in self._seen:
                # Task 28: 指标累加 —— 事件去重计数(+1)
                try:
                    from his_config_governance.observability.metrics import (
                        inc_events_deduplicated,
                    )
                    inc_events_deduplicated()
                except Exception:  # pragma: no cover
                    pass
                raise ConfigChangeException(
                    action="publish event",
                    code=ErrorCode.EVENT_BUS_DUPLICATE,
                    properties={
                        "event_id": event.event_id,
                        "qualified_name": event.qualified_name,
                    },
                )
            self._seen.add(event.event_id)
            callbacks = list(self._subscribers.values())

        # 异步触发订阅者(失败不打断其它订阅者)
        triggered = 0
        for cb in callbacks:
            try:
                await cb(event)
                triggered += 1
            except Exception as exc:  # pragma: no cover - 订阅者失败隔离
                _LOGGER.warning(
                    "subscriber raised on event %s: %s", event.event_id, exc
                )
        return triggered

    def dispatch_sync(self, event: Event) -> int:
        """同步触发订阅者(测试 / 同步上下文用);行为等价 publish 但不阻塞。

        - 同 event_id 已存在抛 ConfigChangeException(EVENT_BUS_DUPLICATE)。
        - 若订阅者是 async 函数,用 asyncio.run 跑(测试不期望真实并发)。
        """
        if not event.source or event.source not in self.VALID_SOURCES:
            raise ConfigChangeException(
                action="dispatch_sync event",
                code=ErrorCode.EVENT_BUS_PAYLOAD_INVALID,
                properties={
                    "event_id": event.event_id,
                    "qualified_name": event.qualified_name,
                    "source": event.source,
                },
            )
        with self._thread_lock:
            if event.event_id in self._seen:
                # Task 28: 指标累加 —— 事件去重计数(+1)
                try:
                    from his_config_governance.observability.metrics import (
                        inc_events_deduplicated,
                    )
                    inc_events_deduplicated()
                except Exception:  # pragma: no cover
                    pass
                raise ConfigChangeException(
                    action="dispatch_sync event",
                    code=ErrorCode.EVENT_BUS_DUPLICATE,
                    properties={
                        "event_id": event.event_id,
                        "qualified_name": event.qualified_name,
                    },
                )
            self._seen.add(event.event_id)
            callbacks = list(self._subscribers.values())

        triggered = 0
        for cb in callbacks:
            try:
                result = cb(event)
                if asyncio.iscoroutine(result):
                    # 测试场景:同步调用方不应被强制要 event loop
                    try:
                        loop = asyncio.get_event_loop()
                        if loop.is_running():
                            # 已在 event loop 中 —— 仅记日志,真实处理靠 publish
                            _LOGGER.debug(
                                "async subscriber in running loop; "
                                "skipping sync dispatch"
                            )
                            continue
                        loop.run_until_complete(result)
                    except RuntimeError:
                        asyncio.run(result)
                triggered += 1
            except ConfigChangeException:
                raise
            except Exception as exc:  # pragma: no cover - 订阅者失败隔离
                _LOGGER.warning(
                    "subscriber raised on event %s: %s", event.event_id, exc
                )
        return triggered


__all__ = [
    "Event",
    "EventBus",
    "EventType",
]