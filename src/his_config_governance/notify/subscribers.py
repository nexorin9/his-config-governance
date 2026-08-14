"""内置订阅者 —— 邮件占位 + 工单占位 + 落地辅助。

## 设计目标

- **占位实现**:邮件 / 工单两个内置订阅者只记录事件,不发真实邮件 / 不开
  真实工单 —— 与 `integrations/his_rest/real_client` 一致,接口形状齐备
  但**不**实连。
- **可观测**:每个占位订阅者通过 `InProcessNotifier.subscriber_failures(name)`
  暴露累计失败次数,便于测试与运维。
- **可替换**:真实部署时只需写一个同协议的订阅者函数 `register_*` 即可替换
  占位实现。
- **审计对齐**:订阅者处理事件时**不**直接写审计(避免审计污染);需要审计
  时调 `audit_log.write_audit()`(由调用方决定)。

## 与 hooks.py 关系

- `hooks.py` 提供 `InProcessNotifier` + 同步 / 异步订阅接口。
- 本模块提供**默认占位订阅者**:`EmailNotificationSubscriber`(邮件) +
  `WorkOrderSubscriber`(工单),以及 `register_builtin_subscribers()` 一键注册。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set

from his_config_governance.notify.hooks import (
    InProcessNotifier,
    NotificationEvent,
    NotifyEventType,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 邮件订阅者(占位)
# ---------------------------------------------------------------------------


@dataclass
class EmailNotificationSubscriber:
    """邮件通知占位 —— 仅记录事件到内存 + 日志,**不**发真实邮件。

    Attributes:
        smtp_url:占位 SMTP URL(默认 `smtp://placeholder.local:25`)。
        recipient_groups:收件人分组列表(信息科 / 物价员 / 医保办 / 药剂护理财务)。
        accepted_events:接受的事件类型,默认 APPLIED + REVOKED + AWAITING_HUMAN。
        sent_log:已"发送"(记录)的邮件占位列表(测试与运维可查)。
    """

    smtp_url: str = "smtp://placeholder.local:25"
    recipient_groups: List[str] = field(
        default_factory=lambda: ["info-dept", "price-admin"],
    )
    accepted_events: List[NotifyEventType] = field(
        default_factory=lambda: [
            NotifyEventType.CHANGE_APPLIED,
            NotifyEventType.CHANGE_REVOKED,
            NotifyEventType.CHANGE_AWAITING_HUMAN,
        ],
    )
    sent_log: List[Dict[str, Any]] = field(default_factory=list)

    NAME = "email_placeholder"

    def __call__(self, event: NotificationEvent) -> None:
        """订阅者回调 —— 占位:仅记录到 sent_log + INFO 日志。"""
        record = {
            "to_groups": list(self.recipient_groups),
            "smtp_url": self.smtp_url,
            "event_id": event.event_id,
            "event_type": event.event_type.value,
            "qualified_name": event.qualified_name,
            "subject": _render_subject(event),
            "body_preview": _render_body_preview(event),
        }
        self.sent_log.append(record)
        _LOGGER.info(
            "email placeholder sent: qn=%s event=%s to=%s",
            event.qualified_name,
            event.event_type.value,
            ",".join(self.recipient_groups),
        )


def _render_subject(event: NotificationEvent) -> str:
    """渲染邮件主题 —— 三秒说明风格(中文)。"""
    if event.event_type == NotifyEventType.CHANGE_APPLIED:
        return f"[HIS 配置] 已生效:{event.qualified_name}"
    if event.event_type == NotifyEventType.CHANGE_REVOKED:
        return f"[HIS 配置] 已撤销:{event.qualified_name}"
    if event.event_type == NotifyEventType.CHANGE_AWAITING_HUMAN:
        return f"[HIS 配置] 等待人工处理:{event.qualified_name}"
    return f"[HIS 配置] 事件:{event.event_type.value}"


def _render_body_preview(event: NotificationEvent) -> str:
    """邮件正文预览(占位,前 80 字符)。"""
    state = event.payload.get("kind", "?")
    return (
        f"配置项 {event.qualified_name} (kind={state}) 在 "
        f"{event.timestamp} 进入 {event.state} 状态。"
    )


# ---------------------------------------------------------------------------
# 工单订阅者(占位)
# ---------------------------------------------------------------------------


@dataclass
class WorkOrderSubscriber:
    """工单占位 —— 仅记录事件到内存 + 日志,**不**开真实工单。

    Attributes:
        ticket_system_url:占位工单系统 URL。
        default_priority:默认工单优先级(`LOW` / `NORMAL` / `HIGH`)。
        accepted_events:接受的事件类型(默认全部触发)。
        ticket_log:已"开"(记录)的工单占位列表。
    """

    ticket_system_url: str = "https://ticket.placeholder.local/api"
    default_priority: str = "NORMAL"
    accepted_events: List[NotifyEventType] = field(
        default_factory=lambda: list(NotifyEventType),
    )
    ticket_log: List[Dict[str, Any]] = field(default_factory=list)

    NAME = "work_order_placeholder"

    def __call__(self, event: NotificationEvent) -> None:
        """订阅者回调 —— 占位:仅记录到 ticket_log + INFO 日志。"""
        priority = self._decide_priority(event)
        record = {
            "ticket_system_url": self.ticket_system_url,
            "priority": priority,
            "event_id": event.event_id,
            "event_type": event.event_type.value,
            "qualified_name": event.qualified_name,
            "title": _render_ticket_title(event),
            "description": _render_ticket_description(event),
        }
        self.ticket_log.append(record)
        _LOGGER.info(
            "work order placeholder opened: qn=%s event=%s priority=%s",
            event.qualified_name,
            event.event_type.value,
            priority,
        )

    def _decide_priority(self, event: NotificationEvent) -> str:
        """按事件类型定优先级 —— 失败 / 等待人工 => HIGH。"""
        if event.event_type == NotifyEventType.CHANGE_AWAITING_HUMAN:
            return "HIGH"
        if event.event_type == NotifyEventType.CHANGE_FAILED:
            return "HIGH"
        if event.event_type == NotifyEventType.CHANGE_APPLIED:
            return self.default_priority
        return self.default_priority


def _render_ticket_title(event: NotificationEvent) -> str:
    """工单标题 —— 简洁可读。"""
    if event.event_type == NotifyEventType.CHANGE_AWAITING_HUMAN:
        return f"等待人工:{event.qualified_name} 状态 {event.state}"
    return f"{event.qualified_name} 状态推进到 {event.state}"


def _render_ticket_description(event: NotificationEvent) -> str:
    """工单描述 —— 含事件 id + 状态时间。"""
    lines = [
        f"事件 ID:{event.event_id}",
        f"事件类型:{event.event_type.value}",
        f"配置项:{event.qualified_name}",
        f"状态:{event.state}",
        f"时间戳:{event.timestamp}",
    ]
    if event.parent_event_id:
        lines.append(f"审计链 parent_event_id:{event.parent_event_id}")
    if event.payload:
        lines.append(f"附加信息:{event.payload}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 一键注册内置订阅者
# ---------------------------------------------------------------------------


def register_builtin_subscribers(
    notifier: InProcessNotifier,
    *,
    email_subscriber: Optional[EmailNotificationSubscriber] = None,
    work_order_subscriber: Optional[WorkOrderSubscriber] = None,
) -> Dict[str, Any]:
    """一键注册两个内置占位订阅者。

    Args:
        notifier:`InProcessNotifier` 实例。
        email_subscriber:自定义邮件订阅者;None 用默认占位。
        work_order_subscriber:自定义工单订阅者;None 用默认占位。

    Returns:
        `{"email": <EmailNotificationSubscriber>, "work_order": <WorkOrderSubscriber>}`。
        供调用方持有引用,以便查询 `sent_log` / `ticket_log`。
    """
    email = email_subscriber or EmailNotificationSubscriber()
    work_order = work_order_subscriber or WorkOrderSubscriber()
    notifier.subscribe(
        email.NAME,
        email,
        accepted_events=email.accepted_events,
    )
    notifier.subscribe(
        work_order.NAME,
        work_order,
        accepted_events=work_order.accepted_events,
    )
    return {"email": email, "work_order": work_order}


__all__ = [
    "EmailNotificationSubscriber",
    "WorkOrderSubscriber",
    "register_builtin_subscribers",
]