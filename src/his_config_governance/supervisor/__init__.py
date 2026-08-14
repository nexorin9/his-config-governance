"""监督器模块 —— 周期/事件触发 + 去重 + 重试退避。

对外暴露:
- `ConfigChangeAuditor`: 监督器核心;`scan_targets` + `enqueue_pipeline` +
  `dedupe_by_qualified_name` + `escalate_to_human` + `apply_human_escalation`。
- `ScanReport`: `scan_targets()` 返回的扫描结果载体。
- `RetryPolicy`: 重试退避策略(指数退避 + 抖动)。
- `backoff_delay` / `retry_with_backoff`: 退避算法 + 重试包装。
- `EscalationOutcome` / `apply_escalation`: Task 23 新增 — 把 ConfigItem.state
  推到 AWAITING_HUMAN_RETRY 升级态的单一入口。
- `EventBus`: 异步事件总线(in-process publish/subscribe);Task 22 扩展 webhook。
- `Event`: 事件载体(event_id / qualified_name / event_type / source)。
- `GovernanceScheduler`: APScheduler 封装 + 周期触发。
"""

from his_config_governance.supervisor.auditor import (
    ConfigChangeAuditor,
    ScanReport,
    ScanOutcome,
)
from his_config_governance.supervisor.event_bus import Event, EventBus, EventType
from his_config_governance.supervisor.retry import (
    EscalationOutcome,
    RetryPolicy,
    apply_escalation,
    backoff_delay,
    retry_with_backoff,
)
from his_config_governance.supervisor.scheduler import (
    GovernanceScheduler,
    SchedulerHandle,
)

__all__ = [
    # 监督器核心
    "ConfigChangeAuditor",
    "ScanReport",
    "ScanOutcome",
    # 重试退避
    "RetryPolicy",
    "backoff_delay",
    "retry_with_backoff",
    # AWAITING_HUMAN_RETRY 升级态(Task 23)
    "EscalationOutcome",
    "apply_escalation",
    # 事件总线(Task 7 轻量版;Task 22 扩展 webhook)
    "Event",
    "EventBus",
    "EventType",
    # 调度器
    "GovernanceScheduler",
    "SchedulerHandle",
]
