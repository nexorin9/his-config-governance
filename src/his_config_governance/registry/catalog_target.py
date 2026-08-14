"""`CatalogTarget` —— 监督器为每个待处理的 ConfigItem 创建的扫描对象。

设计要点:

- **状态机独立于 ConfigState**:`CatalogTargetState` 只表达 *监督器内部*
  待处理状态(QUEUED / PROCESSING / DONE / FAILED),与 `ConfigState`
  (配置本身的合规 / 影响 / 确认 / 回写)互不干扰。
- **last_attempt_at** + **retry_count** —— 监督器去重 + 重试退避的元数据。
- **转 FFDC 异常** —— 状态非法切换或重试超限时,抛 `ConfigChangeException`,
  与 Task 3 错误体系对齐,便于审计链(8xxx)统一收口。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from his_config_governance.domain.errors import ConfigChangeException, ErrorCode


class CatalogTargetState(Enum):
    """CatalogTarget 内部状态。

    - QUEUED —— 监督器已发现 / 入队,等待触发 ConfigChangePipeline。
    - PROCESSING —— 管线已启动。
    - DONE —— 管线跑完,ConfigState 已推进到 APPLIED / REVOKED 之外的合法中间态或终态。
    - FAILED —— 管线抛异常 / 重试超限,转人工升级。
    """

    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    DONE = "DONE"
    FAILED = "FAILED"


# 合法切换邻接表
# DONE → FAILED: Task 23 允许 — 已"完成"的 target 在回写期间网络故障,人工升级时
# 也应能切到 FAILED(并非清白跑完)。原邻接表只允许 DONE → QUEUED,导致 retry
# 后再升级被 INVALID_TRANSITION 拒绝。
_ALLOWED_TARGET_TRANSITIONS: dict = {
    CatalogTargetState.QUEUED: frozenset(
        {CatalogTargetState.PROCESSING, CatalogTargetState.FAILED, CatalogTargetState.DONE}
    ),
    CatalogTargetState.PROCESSING: frozenset(
        {CatalogTargetState.DONE, CatalogTargetState.FAILED}
    ),
    CatalogTargetState.DONE: frozenset(
        {CatalogTargetState.QUEUED, CatalogTargetState.FAILED}
    ),  # 允许再次重入 + 升级人工
    CatalogTargetState.FAILED: frozenset({CatalogTargetState.QUEUED}),  # 人工干预后可重试
}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class CatalogTarget:
    """监督器队列中的一项 —— 待触发管线的 ConfigItem 引用 + 调度元数据。

    Attributes:
        qualified_name: `ConfigItem.qualified_name`;与 ItemRegistry.lookup() 对接。
        event_id: 事件总线投递 id(若有);同 `(qualified_name, event_id)` 去重。
        state: CatalogTargetState(QUEUED / PROCESSING / DONE / FAILED)。
        last_attempt_at: 上次尝试触发时间(UTC)。
        retry_count: 已重试次数。
        note: 自由文本备注(异常摘要 / 触发来源)。
    """

    qualified_name: str
    event_id: Optional[str] = None
    state: CatalogTargetState = CatalogTargetState.QUEUED
    last_attempt_at: Optional[datetime] = None
    retry_count: int = 0
    note: str = ""

    # ---- 状态切换(单一入口) ----

    def transition(self, target: CatalogTargetState, *, note: str = "") -> "CatalogTarget":
        """状态切换;非法切换抛 `ConfigChangeException`。

        - 相同状态 → 幂等(更新 last_attempt_at + note)。
        - QUEUED ↔ DONE / FAILED → 允许(再入队 / 重试)。
        """
        if self.state == target:
            self.last_attempt_at = _utcnow()
            if note:
                self.note = note
            return self

        allowed = _ALLOWED_TARGET_TRANSITIONS.get(self.state, frozenset())
        if target not in allowed:
            raise ConfigChangeException(
                action="transition CatalogTarget state",
                code=ErrorCode.INVALID_TRANSITION,
                properties={
                    "qualified_name": self.qualified_name,
                    "event_id": self.event_id,
                    "current_state": self.state.value,
                    "target_state": target.value,
                    "allowed": sorted(s.value for s in allowed) or ["<终态>"],
                },
            )
        self.state = target
        self.last_attempt_at = _utcnow()
        if note:
            self.note = note
        return self

    # ---- 重试退避辅助 ----

    def mark_retry(self, *, note: str = "") -> "CatalogTarget":
        """重试一次:`retry_count += 1` + 状态回到 QUEUED + 更新 last_attempt_at。"""
        self.retry_count += 1
        return self.transition(CatalogTargetState.QUEUED, note=note or "retry scheduled")

    def mark_failed(self, *, note: str = "") -> "CatalogTarget":
        """标记失败:进入 FAILED,审计链将记录为人工升级事件。"""
        return self.transition(CatalogTargetState.FAILED, note=note or "exceeded retry budget")

    # ---- 序列化 ----

    def to_dict(self) -> dict:
        return {
            "qualified_name": self.qualified_name,
            "event_id": self.event_id,
            "state": self.state.value,
            "last_attempt_at": (
                self.last_attempt_at.isoformat() if self.last_attempt_at else None
            ),
            "retry_count": self.retry_count,
            "note": self.note,
        }


__all__ = [
    "CatalogTarget",
    "CatalogTargetState",
]