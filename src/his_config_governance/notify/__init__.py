"""通知钩子 —— 状态推进触发 webhook + in-process 订阅。

子模块:
- `hooks.py`:核心(`WebhookDispatcher` / `InProcessNotifier` / `NotificationEvent` /
   `NotifyEventType` / `Webhook` / `build_pipeline_notify_hook`)。
- `subscribers.py`:内置占位订阅者(邮件 + 工单)。
"""

from __future__ import annotations

from his_config_governance.notify.hooks import (
    DispatchResult,
    HttpPostFn,
    InProcessNotifier,
    NotificationEvent,
    NotifyEventType,
    Webhook,
    WebhookDispatcher,
    build_pipeline_notify_hook,
    default_http_post,
    emit_notification,
    get_default_notifier,
    reset_default_notifier,
)
from his_config_governance.notify.subscribers import (
    EmailNotificationSubscriber,
    WorkOrderSubscriber,
    register_builtin_subscribers,
)

__all__ = [
    "NotifyEventType",
    "NotificationEvent",
    "Webhook",
    "WebhookDispatcher",
    "DispatchResult",
    "InProcessNotifier",
    "HttpPostFn",
    "build_pipeline_notify_hook",
    "default_http_post",
    "emit_notification",
    "get_default_notifier",
    "reset_default_notifier",
    "EmailNotificationSubscriber",
    "WorkOrderSubscriber",
    "register_builtin_subscribers",
]