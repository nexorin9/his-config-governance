"""7 态配置状态机 + 单一推进入口 `advance()`。

状态机邻接表（ALLOWED_TRANSITIONS）:
- DRAFT → COMPLIANCE_OK / AWAITING_HUMAN_RETRY / REVOKED
- COMPLIANCE_OK → IMPACT_OK / AWAITING_HUMAN_RETRY / REVOKED
- IMPACT_OK → DRYRUN_OK / AWAITING_HUMAN_RETRY / REVOKED
- DRYRUN_OK → AWAITING_CONFIRM / AWAITING_HUMAN_RETRY / REVOKED
- AWAITING_CONFIRM → APPLIED / AWAITING_HUMAN_RETRY / REVOKED
- AWAITING_HUMAN_RETRY → DRAFT / REVOKED
- APPLIED → REVOKED
- REVOKED → （终态）

业务含义:
- DRAFT: 监督器抓到变更,实例化为 ConfigItem,等待第一段合规校验。
- COMPLIANCE_OK: 合规校验通过,等待影响面分析。
- IMPACT_OK: 影响面分析有结论,等待对账模拟。
- DRYRUN_OK: 对账模拟完成,等待人工确认。
- AWAITING_CONFIRM: 等待物价员/医保办/信息科在 CLI/API 显式确认;此时不可回写真实 HIS。
- AWAITING_HUMAN_RETRY: 重试耗尽后转人工升级态;等待 CLI `retry` 推回 DRAFT 重跑
  或 `skip` 推 REVOKED。
- APPLIED: 已成功回写真实 HIS。
- REVOKED: 撤回/拒绝/失败终态;不可重启。

异常:统一复用 `domain.errors.ConfigChangeException`(Task 3 升级版),
包含 FFDC 五字段 + ErrorCode 编号 + 敏感字段脱敏。本模块仅 re-export,
保持旧调用 `ConfigChangeException("...")` 仍可工作（自动归类到
`ErrorCode.INVALID_TRANSITION`)。
"""

from __future__ import annotations

from enum import Enum
from typing import Dict, FrozenSet

from his_config_governance.domain.errors import (
    ConfigChangeException as _FFDCConfigChangeException,
    ErrorCode,
    Severity,
    FFDCContext,
    redact,
)


class ConfigState(Enum):
    """7 态配置状态枚举（含 AWAITING_HUMAN_RETRY 升级态）。"""

    DRAFT = "DRAFT"
    COMPLIANCE_OK = "COMPLIANCE_OK"
    IMPACT_OK = "IMPACT_OK"
    DRYRUN_OK = "DRYRUN_OK"
    AWAITING_CONFIRM = "AWAITING_CONFIRM"
    AWAITING_HUMAN_RETRY = "AWAITING_HUMAN_RETRY"
    APPLIED = "APPLIED"
    REVOKED = "REVOKED"


# 复用 FFDC 版 ConfigChangeException（Task 3 升级后为单一真源）。
# 兼容旧调用 `ConfigChangeException(message)` —— errors.py 已处理。
ConfigChangeException = _FFDCConfigChangeException


# 状态机邻接表（合法跃迁集合）
# AWAITING_HUMAN_RETRY 是 Task 23 新增的第 7 态；所有"管线失败/重试耗尽"分支
# 都可触发该跃迁；AWAITING_HUMAN_RETRY 自身可推回 DRAFT(retry)或 REVOKED(skip)。
ALLOWED_TRANSITIONS: Dict[ConfigState, FrozenSet[ConfigState]] = {
    ConfigState.DRAFT: frozenset(
        {ConfigState.COMPLIANCE_OK, ConfigState.AWAITING_HUMAN_RETRY, ConfigState.REVOKED}
    ),
    ConfigState.COMPLIANCE_OK: frozenset(
        {ConfigState.IMPACT_OK, ConfigState.AWAITING_HUMAN_RETRY, ConfigState.REVOKED}
    ),
    ConfigState.IMPACT_OK: frozenset(
        {ConfigState.DRYRUN_OK, ConfigState.AWAITING_HUMAN_RETRY, ConfigState.REVOKED}
    ),
    ConfigState.DRYRUN_OK: frozenset(
        {ConfigState.AWAITING_CONFIRM, ConfigState.AWAITING_HUMAN_RETRY, ConfigState.REVOKED}
    ),
    ConfigState.AWAITING_CONFIRM: frozenset(
        {ConfigState.APPLIED, ConfigState.AWAITING_HUMAN_RETRY, ConfigState.REVOKED}
    ),
    ConfigState.AWAITING_HUMAN_RETRY: frozenset(
        {ConfigState.DRAFT, ConfigState.REVOKED}
    ),
    ConfigState.APPLIED: frozenset({ConfigState.REVOKED, ConfigState.AWAITING_HUMAN_RETRY}),
    ConfigState.REVOKED: frozenset(),
}


def advance(current: ConfigState, target: ConfigState) -> ConfigState:
    """状态机**唯一**推进入口。

    - 合法跃迁 → 返回 target（即 `current` 推进后的新状态）。
    - 相同状态 → 幂等返回 target（不抛异常）。
    - 非法跃迁 → 抛 `ConfigChangeException`（含 from/to/合法跃迁列表）。

    Args:
        current: 当前状态。
        target: 目标状态。

    Returns:
        target 状态（合法或相同时）。

    Raises:
        ConfigChangeException: 非法跃迁。
    """
    if current == target:
        # 幂等: 相同状态不视为非法跃迁
        return target
    allowed = ALLOWED_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        allowed_list = ", ".join(sorted(s.value for s in allowed)) or "<终态>"
        raise ConfigChangeException(
            f"非法状态跃迁: {current.value} -> {target.value}; "
            f"合法跃迁: [{allowed_list}]"
        )
    return target


def is_terminal(state: ConfigState) -> bool:
    """判断状态是否为终态（REVOKED/APPLIED 视场景而定;此处 APPLIED 仍可撤回）。"""
    return state == ConfigState.REVOKED


__all__ = [
    "ConfigState",
    "ConfigChangeException",
    "ALLOWED_TRANSITIONS",
    "advance",
    "is_terminal",
]
