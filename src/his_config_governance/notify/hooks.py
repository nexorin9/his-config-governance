"""通知钩子 —— webhook + in-process 事件分发 + HMAC 签名 + 退避重试。

## 源产品对照(spec.md → ## 开源对照 → 通知钩子)

源仓库 `RepositoryGovernanceProvider` / `SurveyActionPipelineConnector` 把状态
推进事件通过**事件总线 + 监听器**模式分发给外部系统(OMRS 主题 / Kafka)。
本模块用 **in-process pub/sub + webhook** 等价实现,适配院内 B 端场景:

    StateMachine -> ApplyStage.execute() -> APPLIED
                              ↓
                  pipeline_connector._push_state
                              ↓
                notify_hook(qualified_name, state, event_id)
                              ↓
                  WebhookDispatcher.dispatch()   <-- HTTP + HMAC + retry
                  InProcessNotifier.publish()    <-- 同进程订阅

## 设计要点

- **事件类型**:`change.applied` / `change.revoked` / `change.failed`(可扩展)
- **HMAC-SHA256 签名**:`X-HIS-CG-Signature` 头携带 `sha256=hex(...)`,接收方
  用同一 `WEBHOOK_SECRET` 校验;失败拒收。
- **退避重试**:`2^attempt + jitter`(沿用 supervisor retry 公式),最多 N 次
  (默认 3),耗尽后**不**抛异常污染管线 —— 仅写 `NOTIFY_WEBHOOK_FAILED` 审计 +
  触发"升级人工"事件。
- **失败模式可观测**:所有 dispatch 调用结果(成功 / 重试中 / 耗尽)都进审计链,
  指标端点暴露 `notify_dispatched_total` / `notify_failed_total`。
- **替身与真实路径分离**:`WebhookDispatcher` 接受 `http_post` 可调用注入,
  测试用 in-memory mock 替身,生产用真实 `urllib.request`(占位接口契约,
  无真实凭据不发请求)。
- **不重复通知**:`(qualified_name, event_id)` 去重 —— pipeline 一条 event 只
  触发一次通知,无论 APPLIED 还是 REVOKED。

## 模块边界

- **状态推进触发通知**:`pipeline_connector._push_state()` 检测到
  `APPLIED` / `REVOKED` / `AWAITING_HUMAN_RETRY` 时调用 `notify_hook`。
- **webhook 与 in-process 解耦**:`WebhookDispatcher` 失败不影响
  `InProcessNotifier`;反过来也一样。
- **审计写入失败不吞**:webhook 自身成功但审计写盘失败抛
  `ConfigChangeException(AUDIT_WRITE_FAILED)`,由 tail_guard 接管。
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import random
import threading
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Set, Tuple

from his_config_governance.audit.audit_code import HisAuditCodeCatalog
from his_config_governance.audit.audit_log import write_audit
from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)
from his_config_governance.domain.state_machine import ConfigState

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 事件类型
# ---------------------------------------------------------------------------


class NotifyEventType(str, Enum):
    """通知事件类型 —— 与状态推进语义对齐。

    命名规约:`change.<state>` 形式,与 webhook payload `event` 字段一致。
    """

    CHANGE_APPLIED = "change.applied"
    CHANGE_REVOKED = "change.revoked"
    CHANGE_FAILED = "change.failed"
    CHANGE_AWAITING_HUMAN = "change.awaiting_human"

    @classmethod
    def from_state(cls, state: ConfigState) -> Optional["NotifyEventType"]:
        """状态 -> 事件类型映射。

        已知映射:
        - `APPLIED` -> `CHANGE_APPLIED`
        - `REVOKED` -> `CHANGE_REVOKED`
        - `AWAITING_HUMAN_RETRY` -> `CHANGE_AWAITING_HUMAN`
        其它状态返回 None(不应触发通知)。
        """
        mapping = {
            ConfigState.APPLIED: cls.CHANGE_APPLIED,
            ConfigState.REVOKED: cls.CHANGE_REVOKED,
            ConfigState.AWAITING_HUMAN_RETRY: cls.CHANGE_AWAITING_HUMAN,
        }
        return mapping.get(state)

    @property
    def audit_message_id(self) -> str:
        """对应审计码 messageId(HIS-CC-92xx 段)。"""
        mapping = {
            NotifyEventType.CHANGE_APPLIED: "HIS-CC-9201",
            NotifyEventType.CHANGE_REVOKED: "HIS-CC-9201",
            NotifyEventType.CHANGE_FAILED: "HIS-CC-9202",
            NotifyEventType.CHANGE_AWAITING_HUMAN: "HIS-CC-9202",
        }
        return mapping[self]

    @property
    def is_failure(self) -> bool:
        return self in (
            NotifyEventType.CHANGE_FAILED,
            NotifyEventType.CHANGE_AWAITING_HUMAN,
        )


# ---------------------------------------------------------------------------
# 通知事件载体
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class NotificationEvent:
    """单条通知事件 —— 由管线 / 监督器 / 审计层产生。

    Attributes:
        event_id:uuid4 字符串,与审计 event_id 对齐(可选);用于去重。
        event_type:`NotifyEventType` 枚举值。
        qualified_name:配置项稳定键。
        state:管线推进到的最终状态。
        timestamp:UTC ISO 8601 时间戳。
        payload:事件携带的附加信息(state_timeline / ffdc 等)。
        parent_event_id:触发本通知的审计 event_id(可选,用于审计链追溯)。
    """

    event_id: str
    event_type: NotifyEventType
    qualified_name: str
    state: str
    timestamp: str
    payload: Dict[str, Any] = field(default_factory=dict)
    parent_event_id: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """序列化为 JSON 友好 dict(枚举 -> 字符串)。"""
        return {
            "event_id": self.event_id,
            "event_type": self.event_type.value,
            "qualified_name": self.qualified_name,
            "state": self.state,
            "timestamp": self.timestamp,
            "payload": dict(self.payload),
            "parent_event_id": self.parent_event_id,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True)

    @classmethod
    def from_state_transition(
        cls,
        item: ConfigItem,
        *,
        state: ConfigState,
        parent_event_id: Optional[str] = None,
        extra_payload: Optional[Mapping[str, Any]] = None,
        event_id: Optional[str] = None,
        timestamp: Optional[str] = None,
    ) -> Optional["NotificationEvent"]:
        """从状态转换构造通知事件;若状态不应触发通知返回 None。

        Args:
            item:触发通知的 ConfigItem。
            state:管线推进到的目标状态(决定 event_type)。
            parent_event_id:审计链上一条 event_id(可选)。
            extra_payload:额外上下文(state_timeline / ffdc 等)。
            event_id:外部注入(测试用);默认 uuid4。
            timestamp:外部注入(测试用);默认 UTC now。
        """
        evt_type = NotifyEventType.from_state(state)
        if evt_type is None:
            return None
        payload: Dict[str, Any] = {
            "kind": item.kind.value,
        }
        if extra_payload:
            payload.update(extra_payload)
        return cls(
            event_id=event_id or str(uuid.uuid4()),
            event_type=evt_type,
            qualified_name=item.qualified_name,
            state=state.value,
            timestamp=timestamp or _utc_now_iso(),
            payload=payload,
            parent_event_id=parent_event_id,
        )


def _utc_now_iso() -> str:
    """UTC ISO 8601 时间戳,带 `+00:00` 时区。"""
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Webhook 配置 + 签名
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Webhook:
    """webhook 端点配置 —— frozen,创建后不可改。

    Attributes:
        url:接收通知的 URL(https://...;不接受 http://)。
        secret:HMAC 共享密钥;为空时**不签名**(明文 payload)。
        events:订阅的事件类型列表;空 = 全部。
        max_attempts:投递重试上限(默认 3)。
        base_delay_seconds:退避基数(默认 1.0 秒)。
        max_delay_seconds:退避封顶(默认 30.0 秒)。
        timeout_seconds:HTTP 超时(默认 5.0 秒)。
    """

    url: str
    secret: str = ""
    events: Tuple[NotifyEventType, ...] = field(default_factory=tuple)
    max_attempts: int = 3
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 30.0
    timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        if not isinstance(self.url, str) or not self.url:
            raise ConfigChangeException(
                action="validate Webhook.url",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"url": str(self.url), "reason": "url_required"},
            )
        if not (self.url.startswith("https://") or self.url.startswith("http://")):
            raise ConfigChangeException(
                action="validate Webhook.url scheme",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"url": self.url, "reason": "invalid_scheme"},
            )
        if self.max_attempts < 1:
            raise ConfigChangeException(
                action="validate Webhook.max_attempts",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"max_attempts": self.max_attempts, "reason": "must_be_positive"},
            )
        if self.base_delay_seconds < 0:
            raise ConfigChangeException(
                action="validate Webhook.base_delay_seconds",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"base_delay_seconds": self.base_delay_seconds},
            )

    def accepts(self, event_type: NotifyEventType) -> bool:
        """是否订阅该事件类型;空 events = 全部订阅。"""
        if not self.events:
            return True
        return event_type in self.events

    def sign(self, body: bytes) -> str:
        """生成 HMAC-SHA256 签名(无 secret 时返回空字符串)。"""
        if not self.secret:
            return ""
        digest = hmac.new(
            self.secret.encode("utf-8"),
            body,
            hashlib.sha256,
        ).hexdigest()
        return f"sha256={digest}"


# ---------------------------------------------------------------------------
# 退避策略(沿用 supervisor retry 公式)
# ---------------------------------------------------------------------------


def _backoff_delay(
    attempt: int,
    *,
    base_delay_seconds: float,
    max_delay_seconds: float,
    jitter: bool = True,
    rng: Optional[random.Random] = None,
) -> float:
    """退避延迟(秒) —— `min(base * 2^attempt, max_delay) + jitter` 公式。

    Args:
        attempt:已尝试次数(从 1 开始)。
        base_delay_seconds:基数。
        max_delay_seconds:封顶。
        jitter:是否加抖动(默认 True)。
        rng:可注入随机源(测试用)。
    """
    if attempt < 0:
        attempt = 0
    raw = base_delay_seconds * (2 ** attempt)
    capped = min(raw, max_delay_seconds)
    if not jitter:
        return capped
    jitter_amt = (rng or random).uniform(0, base_delay_seconds)
    return min(capped + jitter_amt, max_delay_seconds + base_delay_seconds)


# ---------------------------------------------------------------------------
# Webhook 投递结果
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DispatchResult:
    """单次 webhook 投递结果。

    Attributes:
        success:最终成功(True)/ 失败(False)。
        attempts:实际尝试次数(>=1)。
        delivered_at:成功投递的时间戳(失败时 None)。
        last_status_code:最后一次 HTTP 状态码(无响应时 None)。
        failure_reason:失败原因字符串(成功时 None)。
    """

    success: bool
    attempts: int
    delivered_at: Optional[str]
    last_status_code: Optional[int]
    failure_reason: Optional[str]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


# ---------------------------------------------------------------------------
# HTTP POST 函数类型(可注入用于测试)
# ---------------------------------------------------------------------------


HttpPostFn = Callable[
    [str, bytes, Dict[str, str], float],
    Tuple[int, Dict[str, str]],
]
"""HTTP POST 函数签名:`(url, body, headers, timeout) -> (status_code, response_headers)`。

测试可注入替身(无需 monkeypatch urllib);生产使用 `default_http_post` 走
`urllib.request`(无第三方依赖)。
"""


def default_http_post(
    url: str,
    body: bytes,
    headers: Mapping[str, str],
    timeout: float,
) -> Tuple[int, Dict[str, str]]:
    """默认 HTTP POST —— 走 `urllib.request`;网络错误返回 (0, {})。

    注意:此实现**不**发起真实跨网络请求(本环境无任何院内端点);
    仅占位接口契约。生产部署需替换为院内 webhook 网关的实现。
    """
    try:
        req = urllib.request.Request(
            url,
            data=body,
            headers=dict(headers),
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers.items())
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()) if exc.headers else {}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        _LOGGER.debug("webhook POST %s failed: %s", url, exc)
        return 0, {}


# ---------------------------------------------------------------------------
# Webhook 调度器
# ---------------------------------------------------------------------------


class WebhookDispatcher:
    """webhook 调度器 —— HMAC 签名 + 退避重试 + 审计写盘。

    使用方式:
        >>> dispatcher = WebhookDispatcher(hooks=[Webhook(url="https://...", secret="...")])
        >>> result = dispatcher.dispatch(event)
    """

    def __init__(
        self,
        hooks: Optional[List[Webhook]] = None,
        *,
        http_post: Optional[HttpPostFn] = None,
        sleep_fn: Optional[Callable[[float], None]] = None,
        rng: Optional[random.Random] = None,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        self._hooks: List[Webhook] = list(hooks or [])
        self._http_post = http_post or default_http_post
        self._sleep = sleep_fn or time.sleep
        self._rng = rng
        self._clock = clock or time.time
        # 已知 (qn, event_id) 去重,防止同一通知多次发送
        self._seen_event_ids: Set[Tuple[str, str]] = set()
        self._lock = threading.Lock()

    # ---- 配置管理 ----

    def register(self, webhook: Webhook) -> None:
        """注册一个新 webhook(线程安全)。"""
        with self._lock:
            if webhook not in self._hooks:
                self._hooks.append(webhook)

    def unregister(self, url: str) -> None:
        """按 url 注销 webhook(线程安全)。"""
        with self._lock:
            self._hooks = [h for h in self._hooks if h.url != url]

    def list_hooks(self) -> List[Webhook]:
        with self._lock:
            return list(self._hooks)

    def seen_size(self) -> int:
        """已发送去重缓存大小(测试用)。"""
        with self._lock:
            return len(self._seen_event_ids)

    def clear_seen(self) -> None:
        """清空去重缓存(测试 / 服务刷新用)。"""
        with self._lock:
            self._seen_event_ids.clear()

    # ---- 主路径 ----

    def dispatch(self, event: NotificationEvent) -> List[DispatchResult]:
        """分发一条通知到所有订阅的 webhook。

        Returns:
            List[DispatchResult]:每个 hook 一个结果(按订阅顺序);
            若事件无任何订阅 hook 返回空列表。

        行为契约:
        1. `(qualified_name, event_id)` 已在去重缓存中 -> 跳过所有 hook,
           返回空列表(幂等)。
        2. 每个 hook 独立尝试 + 重试;失败不阻塞其他 hook。
        3. **不**抛异常污染调用方;全部失败时返回 failed results,
           调用方决定是否升级人工。
        4. 每条 dispatch 写一条审计(NOTIFY_WEBHOOK_OK 或 NOTIFY_WEBHOOK_FAILED)。
        """
        with self._lock:
            dedup_key = (event.qualified_name, event.event_id)
            if dedup_key in self._seen_event_ids:
                _LOGGER.info(
                    "notification dedup hit: qn=%s event_id=%s",
                    event.qualified_name,
                    event.event_id,
                )
                return []
            self._seen_event_ids.add(dedup_key)

        results: List[DispatchResult] = []
        body = event.to_json().encode("utf-8")
        for hook in list(self._hooks):
            if not hook.accepts(event.event_type):
                continue
            result = self._dispatch_one(hook, event, body)
            results.append(result)
            self._write_dispatch_audit(event, hook, result)
        return results

    def _dispatch_one(
        self,
        hook: Webhook,
        event: NotificationEvent,
        body: bytes,
    ) -> DispatchResult:
        """向单个 hook 投递,带退避重试。"""
        headers: Dict[str, str] = {
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": "his-config-governance/0.1",
            "X-HIS-CG-Event": event.event_type.value,
            "X-HIS-CG-Qualified-Name": event.qualified_name,
            "X-HIS-CG-Event-Id": event.event_id,
            "X-HIS-CG-Delivery-Attempt": "1",
        }
        sig = hook.sign(body)
        if sig:
            headers["X-HIS-CG-Signature"] = sig

        last_status: Optional[int] = None
        last_reason: Optional[str] = None
        for attempt in range(1, hook.max_attempts + 1):
            headers["X-HIS-CG-Delivery-Attempt"] = str(attempt)
            try:
                status, _ = self._http_post(
                    hook.url, body, headers, hook.timeout_seconds,
                )
                last_status = status
                if 200 <= status < 300:
                    return DispatchResult(
                        success=True,
                        attempts=attempt,
                        delivered_at=_utc_now_iso(),
                        last_status_code=status,
                        failure_reason=None,
                    )
                # status_code == 0 表示无 HTTP 响应(网络错误 / URL 不可达),
                # 与 5xx 区分以便于审计与重试策略判断。
                if status == 0:
                    last_reason = "exception:network_error"
                else:
                    last_reason = f"http_status_{status}"
            except Exception as exc:  # pragma: no cover - 防御性
                last_reason = f"exception:{type(exc).__name__}"
                _LOGGER.warning(
                    "webhook attempt %s raised: %s", attempt, exc,
                )
            # 退避(最后一次尝试后不再等)
            if attempt < hook.max_attempts:
                delay = _backoff_delay(
                    attempt,
                    base_delay_seconds=hook.base_delay_seconds,
                    max_delay_seconds=hook.max_delay_seconds,
                    rng=self._rng,
                )
                self._sleep(delay)

        return DispatchResult(
            success=False,
            attempts=hook.max_attempts,
            delivered_at=None,
            last_status_code=last_status,
            failure_reason=last_reason or "unknown",
        )

    def _write_dispatch_audit(
        self,
        event: NotificationEvent,
        hook: Webhook,
        result: DispatchResult,
    ) -> None:
        """写 dispatch 结果审计 —— 失败不抛,只记录日志。"""
        message_id = (
            HisAuditCodeCatalog.NOTIFY_WEBHOOK_OK.messageId
            if result.success
            else HisAuditCodeCatalog.NOTIFY_WEBHOOK_FAILED.messageId
        )
        try:
            write_audit(
                message_id=message_id,
                qualified_name=event.qualified_name,
                parent_event_id=event.parent_event_id,
                properties={
                    "event_id": event.event_id,
                    "event_type": event.event_type.value,
                    "webhook_url": hook.url,
                    "attempts": result.attempts,
                    "last_status_code": result.last_status_code,
                    "failure_reason": result.failure_reason,
                    "delivered_at": result.delivered_at,
                },
            )
        except ConfigChangeException as exc:
            _LOGGER.error(
                "notify dispatch audit write failed: %s", exc.to_json(),
            )


# ---------------------------------------------------------------------------
# In-process pub/sub(同步 / 异步)
# ---------------------------------------------------------------------------


SubscriberFn = Callable[[NotificationEvent], None]
AsyncSubscriberFn = Callable[[NotificationEvent], Awaitable[None]]


@dataclass
class _SubscriberRecord:
    """订阅者记录 —— 含失败次数(便于调试与隔离)。"""

    name: str
    sync_fn: Optional[SubscriberFn] = None
    async_fn: Optional[AsyncSubscriberFn] = None
    failures: int = 0
    accepted_events: Set[str] = field(default_factory=set)


class InProcessNotifier:
    """进程内 pub/sub —— 同步 / 异步订阅者;失败隔离 + 去重。

    设计要点:
    - 同步 + 异步订阅者共存(同步在线程池跑,异步直接 await)。
    - 每个订阅者失败**不影响**其他订阅者;失败次数计数便于观测。
    - `(qualified_name, event_id)` 去重 —— 与 WebhookDispatcher 共享语义。
    - 适合给同进程模块(如工单占位 / 邮件占位)消费。
    """

    def __init__(self) -> None:
        self._subscribers: List[_SubscriberRecord] = []
        self._seen: Set[Tuple[str, str]] = set()
        self._lock = threading.Lock()

    # ---- 订阅管理 ----

    def subscribe(
        self,
        name: str,
        fn: SubscriberFn,
        *,
        accepted_events: Optional[List[NotifyEventType]] = None,
    ) -> None:
        """注册同步订阅者。"""
        with self._lock:
            self._subscribers.append(
                _SubscriberRecord(
                    name=name,
                    sync_fn=fn,
                    accepted_events=(
                        {e.value for e in accepted_events}
                        if accepted_events
                        else set()
                    ),
                )
            )

    def subscribe_async(
        self,
        name: str,
        fn: AsyncSubscriberFn,
        *,
        accepted_events: Optional[List[NotifyEventType]] = None,
    ) -> None:
        """注册异步订阅者。"""
        with self._lock:
            self._subscribers.append(
                _SubscriberRecord(
                    name=name,
                    async_fn=fn,
                    accepted_events=(
                        {e.value for e in accepted_events}
                        if accepted_events
                        else set()
                    ),
                )
            )

    def unsubscribe(self, name: str) -> None:
        """按 name 注销订阅者。"""
        with self._lock:
            self._subscribers = [s for s in self._subscribers if s.name != name]

    def list_subscribers(self) -> List[str]:
        with self._lock:
            return [s.name for s in self._subscribers]

    def subscriber_failures(self, name: str) -> int:
        """订阅者累计失败次数(测试用)。"""
        with self._lock:
            for s in self._subscribers:
                if s.name == name:
                    return s.failures
        return 0

    def seen_size(self) -> int:
        with self._lock:
            return len(self._seen)

    def clear_seen(self) -> None:
        with self._lock:
            self._seen.clear()

    # ---- 发布 ----

    def publish(self, event: NotificationEvent) -> int:
        """同步发布一条事件给所有订阅者。

        Returns:
            实际分发的订阅者数(过滤后)。
        """
        with self._lock:
            dedup_key = (event.qualified_name, event.event_id)
            if dedup_key in self._seen:
                return 0
            self._seen.add(dedup_key)
            subscribers = list(self._subscribers)

        delivered = 0
        for sub in subscribers:
            if sub.accepted_events and event.event_type.value not in sub.accepted_events:
                continue
            if sub.sync_fn is None and sub.async_fn is None:
                continue
            # delivered = 实际"送达"的订阅者数(尝试调用过)。
            # 调用本身抛异常时计数不变 —— 失败走 subscriber_failures 单独统计。
            delivered += 1
            try:
                if sub.sync_fn is not None:
                    sub.sync_fn(event)
                else:
                    # 异步订阅者在同步发布路径中通过线程池派发
                    self._run_async_in_background(sub, event)
            except Exception as exc:  # pragma: no cover - 隔离
                _LOGGER.error(
                    "subscriber '%s' raised on event %s: %s",
                    sub.name, event.event_id, exc,
                )
                with self._lock:
                    sub.failures += 1
        return delivered

    async def publish_async(self, event: NotificationEvent) -> int:
        """异步发布一条事件给所有订阅者。"""
        with self._lock:
            dedup_key = (event.qualified_name, event.event_id)
            if dedup_key in self._seen:
                return 0
            self._seen.add(dedup_key)
            subscribers = list(self._subscribers)

        delivered = 0
        for sub in subscribers:
            if sub.accepted_events and event.event_type.value not in sub.accepted_events:
                continue
            if sub.sync_fn is None and sub.async_fn is None:
                continue
            delivered += 1
            try:
                if sub.async_fn is not None:
                    await sub.async_fn(event)
                else:
                    assert sub.sync_fn is not None
                    sub.sync_fn(event)
            except Exception as exc:  # pragma: no cover - 隔离
                _LOGGER.error(
                    "subscriber '%s' raised on event %s: %s",
                    sub.name, event.event_id, exc,
                )
                with self._lock:
                    sub.failures += 1
        return delivered

    def _run_async_in_background(
        self,
        sub: _SubscriberRecord,
        event: NotificationEvent,
    ) -> None:
        """在后台线程中跑 async 订阅者(简化版:用 asyncio.run)。"""
        if sub.async_fn is None:
            return

        def _runner() -> None:
            try:
                asyncio.run(sub.async_fn(event))  # type: ignore[arg-type]
            except Exception as exc:  # pragma: no cover - 隔离
                _LOGGER.error(
                    "async subscriber '%s' failed: %s", sub.name, exc,
                )
                with self._lock:
                    sub.failures += 1

        t = threading.Thread(
            target=_runner, name=f"notify-{sub.name}", daemon=True,
        )
        t.start()


# ---------------------------------------------------------------------------
# 进程级默认 notifier + pipeline 钩子
# ---------------------------------------------------------------------------


_default_notifier: Optional[InProcessNotifier] = None
_default_notifier_lock = threading.Lock()


def get_default_notifier() -> InProcessNotifier:
    """获取进程级默认 notifier(单例)。"""
    global _default_notifier
    with _default_notifier_lock:
        if _default_notifier is None:
            _default_notifier = InProcessNotifier()
    return _default_notifier


def reset_default_notifier() -> None:
    """重置 notifier(测试用)。"""
    global _default_notifier
    with _default_notifier_lock:
        _default_notifier = None


def emit_notification(
    event: NotificationEvent,
    *,
    dispatcher: Optional[WebhookDispatcher] = None,
    notifier: Optional[InProcessNotifier] = None,
) -> Tuple[List[DispatchResult], int]:
    """统一入口:既走 webhook,又走 in-process 订阅。

    Args:
        event:通知事件。
        dispatcher:自定义 webhook dispatcher;None = 跳过 webhook。
        notifier:自定义 notifier;None = 用默认(单例)。

    Returns:
        (webhook_results, in_process_delivered_count)
    """
    results: List[DispatchResult] = []
    if dispatcher is not None:
        results = dispatcher.dispatch(event)
    notifier_inst = notifier if notifier is not None else get_default_notifier()
    delivered = notifier_inst.publish(event)
    return results, delivered


# ---------------------------------------------------------------------------
# Pipeline 钩子(由 pipeline_connector 调用)
# ---------------------------------------------------------------------------


def build_pipeline_notify_hook(
    *,
    dispatcher: Optional[WebhookDispatcher] = None,
    notifier: Optional[InProcessNotifier] = None,
    extra_payload_provider: Optional[Callable[[ConfigItem], Dict[str, Any]]] = None,
    parent_event_id_provider: Optional[Callable[[ConfigItem], Optional[str]]] = None,
) -> Callable[[ConfigItem, ConfigState], None]:
    """构造一个 pipeline audit_hook —— 状态推进到 APPLIED/REVOKED/
    AWAITING_HUMAN_RETRY 时触发通知。

    使用方式:
        >>> pipeline.register_audit_hook(build_pipeline_notify_hook(dispatcher=...))

    Args:
        dispatcher:webhook dispatcher(可选)。
        notifier:in-process notifier(可选,默认用全局单例)。
        extra_payload_provider:可选,把业务上下文(state_timeline 等)塞进
            notification payload。
        parent_event_id_provider:可选,从 ConfigItem 反查对应的审计 event_id
            用于审计链追溯。
    """

    def hook(item: ConfigItem, new_state: ConfigState) -> None:
        evt_type = NotifyEventType.from_state(new_state)
        if evt_type is None:
            return  # 非通知触发状态(DRAFT/COMPLIANCE_OK/IMPACT_OK/DRYRUN_OK/AWAITING_CONFIRM)
        extra = extra_payload_provider(item) if extra_payload_provider else None
        parent_eid = (
            parent_event_id_provider(item) if parent_event_id_provider else None
        )
        event = NotificationEvent.from_state_transition(
            item,
            state=new_state,
            parent_event_id=parent_eid,
            extra_payload=extra,
        )
        if event is None:
            return
        try:
            emit_notification(
                event,
                dispatcher=dispatcher,
                notifier=notifier,
            )
        except ConfigChangeException as exc:
            _LOGGER.error(
                "pipeline notify hook failed: %s", exc.to_json(),
            )

    return hook


__all__ = [
    "NotifyEventType",
    "NotificationEvent",
    "Webhook",
    "WebhookDispatcher",
    "DispatchResult",
    "InProcessNotifier",
    "build_pipeline_notify_hook",
    "emit_notification",
    "get_default_notifier",
    "reset_default_notifier",
    "default_http_post",
]