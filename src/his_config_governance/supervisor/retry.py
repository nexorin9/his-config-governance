"""重试退避策略 + 人工升级流程 —— 指数退避 + 抖动 + AWAITING_HUMAN_RETRY 升级态。

## 源产品对照

源仓库 `CatalogTargetManager` 的 `audit-tries` 字段在失败后多次重试;此处
抽象为 `RetryPolicy` + `backoff_delay(attempt)` + `retry_with_backoff()` +
`EscalationHandler` + `EscalationOutcome` + `apply_escalation()`。

## 退避公式

`delay(attempt) = min(base_delay * 2^attempt, max_delay) + jitter`

- `attempt` 从 0 开始(0=第一次重试,1=第二次……)。
- `jitter` 取 `[0, base_delay)` 之间的随机抖动,防止雪崩。
- `max_delay` 上限封顶,防止退避到不可用值。

## 失败升级

当 `attempt >= max_attempts` 时,`retry_with_backoff()` 返回 `RetryExhausted`,
监督器把状态置 FAILED 并写 FFDC(ErrorCode.SUPERVISOR_BACKOFF_TRIPPED),
等待人工在 CLI 介入。

## AWAITING_HUMAN_RETRY 升级态（Task 23）

业务语义:
- 监督器 / 管线连续失败 N 次(默认 3 次)后,ConfigItem 状态机进入
  `AWAITING_HUMAN_RETRY`(本状态在 `domain/state_machine.py`)。
- 该状态可由人工在 CLI 介入:`his-cg retry <qn>` 推回 `DRAFT` 重跑管线;
  `his-cg skip <qn>` 推 `REVOKED` 终止。
- 升级路径:`apply_escalation()` 把 ConfigItem.state 推到
  `AWAITING_HUMAN_RETRY` + CatalogTarget.state 推到 `FAILED` + 写
  SUPERVISOR_BACKOFF_TRIPPED 审计;**不**回写真实 HIS。

## 责任边界

`retry_with_backoff()` 只关心"重试 + 退避 + 超限抛错";不直接做"状态推进"
—— 状态推进由 `apply_escalation()` 在 caller 侧执行。
"""

from __future__ import annotations

import logging
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional, TypeVar

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode
from his_config_governance.domain.state_machine import ConfigState, advance

_LOGGER = logging.getLogger(__name__)

T = TypeVar("T")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class RetryPolicy:
    """重试退避策略。

    Attributes:
        max_attempts: 最大尝试次数(含首次);超过后升级人工。
        base_delay_seconds: 退避基准秒数;实际 delay = base * 2^attempt + jitter。
        max_delay_seconds: 单次退避上限,防止极端值。
        jitter: 是否叠加抖动;默认 True。
    """

    max_attempts: int = 3
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 30.0
    jitter: bool = True

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError(
                f"max_attempts must be >= 1, got {self.max_attempts}"
            )
        if self.base_delay_seconds <= 0:
            raise ValueError(
                f"base_delay_seconds must be > 0, got {self.base_delay_seconds}"
            )
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError(
                f"max_delay_seconds ({self.max_delay_seconds}) must be >= "
                f"base_delay_seconds ({self.base_delay_seconds})"
            )


def backoff_delay(
    attempt: int,
    policy: RetryPolicy,
    *,
    rng: Optional[random.Random] = None,
) -> float:
    """计算第 `attempt` 次重试的等待秒数(attempt 从 0 起)。

    公式:`min(base * 2^attempt, max_delay) + jitter`

    Args:
        attempt: 重试序号(0 = 首次失败后的第一次重试)。
        policy: 重试策略。
        rng: 随机源(测试注入确定性);默认使用全局 random。

    Returns:
        等待秒数(float,秒)。
    """
    if attempt < 0:
        attempt = 0
    base = policy.base_delay_seconds
    delay = min(base * (2 ** attempt), policy.max_delay_seconds)
    if policy.jitter:
        jitter_amount = rng.random() * base if rng else random.random() * base
        delay += jitter_amount
    # 再次封顶(防止 jitter 越过 max_delay)
    return float(min(delay, policy.max_delay_seconds + base))


def retry_with_backoff(
    func: Callable[..., T],
    *args: Any,
    policy: RetryPolicy = RetryPolicy(),
    on_failure: Optional[Callable[[int, BaseException], None]] = None,
    sleep: Optional[Callable[[float], None]] = None,
    **kwargs: Any,
) -> T:
    """带退避的重试包装 —— 把可调用对象跑过最大尝试次数。

    Args:
        func: 要执行的可调用对象;每次调用失败抛 `BaseException` 即重试。
        *args/**kwargs: 透传给 func。
        policy: 重试策略。
        on_failure: 每次失败的回调(attempt_index, exception);用于审计写盘。
                    不抛错(审计失败不污染重试主路径)。
        sleep: 等待函数(默认 time.sleep);测试可注入 fake sleep。

    Returns:
        func 成功返回值。

    Raises:
        ConfigChangeException(ErrorCode.SUPERVISOR_BACKOFF_TRIPPED):
            超过 max_attempts 后升级。FFDC 字段含 attempts / last_exception。
    """
    if sleep is None:
        import time as _time
        sleep = _time.sleep

    last_exc: Optional[BaseException] = None
    for attempt_idx in range(policy.max_attempts):
        try:
            return func(*args, **kwargs)
        except BaseException as exc:  # noqa: BLE001 - 故意捕获所有异常以便重试
            last_exc = exc
            if on_failure is not None:
                try:
                    on_failure(attempt_idx, exc)
                except Exception as callback_exc:  # pragma: no cover
                    _LOGGER.warning("on_failure callback raised: %s", callback_exc)
            if attempt_idx + 1 < policy.max_attempts:
                delay = backoff_delay(attempt_idx, policy)
                sleep(delay)
            # 最后一轮不再 sleep,直接落入失败分支
    raise ConfigChangeException(
        action="retry_with_backoff exhausted",
        code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
        properties={
            "max_attempts": policy.max_attempts,
            "last_caught": (
                f"{type(last_exc).__name__}: {last_exc}" if last_exc else None
            ),
        },
        caused_by=last_exc,
    )


# ---------------------------------------------------------------------------
# AWAITING_HUMAN_RETRY 升级态(Task 23)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EscalationOutcome:
    """升级结果载体 —— `apply_escalation()` 的返回值。

    Attributes:
        item: 升级后的 ConfigItem(state == AWAITING_HUMAN_RETRY)。
        previous_state: 升级前的 ConfigItem.state。
        upgraded_at: 升级时间(UTC ISO 8601)。
        reason: 升级原因(可读,来自原异常)。
        error_code: 升级触发的 ErrorCode(便于审计反查)。
    """

    item: ConfigItem
    previous_state: ConfigState
    upgraded_at: str
    reason: str
    error_code: ErrorCode

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.item.qualified_name,
            "previous_state": self.previous_state.value,
            "new_state": self.item.state.value,
            "upgraded_at": self.upgraded_at,
            "reason": self.reason,
            "error_code": self.error_code.message_id,
        }


def apply_escalation(
    item: ConfigItem,
    exc: BaseException,
    *,
    now: Optional[datetime] = None,
) -> EscalationOutcome:
    """把 ConfigItem.state 推进到 AWAITING_HUMAN_RETRY,等待人工介入。

    **职责单一**:
    1. 通过 `state_machine.advance()` 把状态从当前态推到 `AWAITING_HUMAN_RETRY`。
    2. 返回升级结果(包含 previous_state + upgraded_at + reason);**不**写审计,
       **不**改 CatalogTarget 状态——这两个由 caller 负责(避免本函数依赖过多)。

    Args:
        item: 当前 ConfigItem(state 通常为 DRAFT 或中间失败态)。
        exc: 触发升级的异常(用于 reason 字段)。
        now: 升级时间(UTC);None = 当前时间。供测试注入确定性。

    Returns:
        EscalationOutcome —— 升级后的 ConfigItem + 元数据。

    Raises:
        ConfigChangeException: 非法跃迁抛 INVALID_TRANSITION(由 advance 抛出)。

    Notes:
        - REVOKED 终态不能升级(advance() 会拒绝)。
        - AWAITING_HUMAN_RETRY 自身不能升级到 AWAITING_HUMAN_RETRY(去重约定);
          advance() 对相同状态幂等返回 target,但本函数特判 — 若当前已是
          AWAITING_HUMAN_RETRY,直接返回当前 item + 幂等标记,避免重复"升级"
          写多条审计。
    """
    # 幂等:已经是 AWAITING_HUMAN_RETRY → 直接返回
    if item.state == ConfigState.AWAITING_HUMAN_RETRY:
        upgraded_at = (now or _utcnow()).isoformat()
        return EscalationOutcome(
            item=item,
            previous_state=ConfigState.AWAITING_HUMAN_RETRY,
            upgraded_at=upgraded_at,
            reason="already_in_awaiting_human_retry",
            error_code=ErrorCode.SUPERVISOR_BACKOFF_TRIPPED,
        )

    error_code = (
        exc.error_code
        if isinstance(exc, ConfigChangeException)
        else ErrorCode.SUPERVISOR_BACKOFF_TRIPPED
    )
    previous_state = item.state
    new_state = advance(previous_state, ConfigState.AWAITING_HUMAN_RETRY)
    upgraded_item = item.with_state(new_state)
    upgraded_at = (now or _utcnow()).isoformat()

    reason = (
        exc.to_json()
        if isinstance(exc, ConfigChangeException)
        else f"{type(exc).__name__}: {exc}"
    )

    return EscalationOutcome(
        item=upgraded_item,
        previous_state=previous_state,
        upgraded_at=upgraded_at,
        reason=reason,
        error_code=error_code,
    )


__all__ = [
    "RetryPolicy",
    "backoff_delay",
    "retry_with_backoff",
    "EscalationOutcome",
    "apply_escalation",
]
