"""人工确认阶段深度版 —— CLI/API 入口 + state 锁 + 并发互斥 + token 生命周期。

## 业务背景

治理管线跑完 `dryrun` 后,状态推进到 `AWAITING_CONFIRM`,等待物价员/
医保办/信息科在 CLI/API 显式确认(状态机推进入口仍由 `state_machine.
advance()` 唯一把控)。

任务 19 的关键不变量:

- **AWAITING_CONFIRM 是闸口**:未确认状态不进入 `apply`,已撤回/已
  APPLIED 的不允许再次 confirm
- **CLI/API 双入口**:`his-cg confirm <qn> --event-id <id> --user <id>`
  与 `POST /changes/{qualified_name}/confirm` 等价
- **并发互斥**:同一 `(qualified_name, event_id)` 在持久层有 `UniqueConstraint`
  + Python 层 `threading.Lock` 双保险;第二个并发请求收到 `CONFIRM_CONFLICT`
  → API 转 409 Conflict
- **token 生命周期**:发证 `issued_at` → 超时 `expires_at` → 消费 `confirmed_at`
  全部 ISO 8601 + UTC,持久化到 `approvals` 表
- **FFDC 五字段**:`reportedClassName` / `reportedActionDescription` /
  `reportedCausedBy` / `relatedProperties` / `caught` 与开放元数据治理
  框架 `FirstFailureDataCapture` 1:1 对齐(对齐 spec.md → ## 开源对照)

## 与 spec.md 对齐

- spec.md → 工作闭环验收故事:`confirm 未通过不 apply`
- spec.md → 状态生命周期:6 态 → 7 态(+REVOKED);AWAITING_CONFIRM 是闸口
- spec.md → 闭环维度:**幂等并发重试** / **确认回写** / **审计写盘**

## 设计取舍

- **Approval ORM 已在 Task 11 建表**:`approvals` 表含 `UniqueConstraint(qn, event_id)`,
  本任务复用而不重建表结构(避免 alembic migration 叠加)
- **状态锁在内存层而非持久层**:同一进程内 `threading.Lock(qn, event_id)`
  避免"数据库往返期间两次 confirm 都认为自己是第一个"的窗口期;**不同进程
  跨机器则靠 DB unique constraint 兜底**
- **CLI/API 一致性**:`ConfirmService.issue()` 与 `ConfirmService.confirm()`
  双入口,内部走同一把锁 + 同一份 audit hook;测试可注入 fake service
- **超时未确认保持 AWAITING_CONFIRM**:state 不在 `APPLIED` 也未被 `REVOKED`,
  等待人工二次介入;`expires_at` 仅作为 token 层的过期信号,**不**自动回
  REVOKED(spec.md 未要求自动超时撤销,留作后续 task)
- **失败可恢复**:`ConfirmService.confirm()` 抛 FFDC 时,token 仍保留(供
  运维查证);DB 已写入的 approvals 行不删(审计可追溯)
"""

from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Optional, Protocol

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# ConfirmationToken —— 人工确认令牌载体
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ConfirmationToken:
    """人工确认 token —— 任务 5 基础版的扩展版,加 issued/expires 生命周期。

    字段命名对齐 spec.md → 持久化 (Approval ORM 的列名):

        qualified_name    → approvals.qualified_name
        event_id          → approvals.event_id
        confirmed_by      → approvals.confirmed_by (用户标识,非空)
        confirmed_at      → approvals.confirmed_at (UTC ISO 8601)
        issued_at         → approvals.issued_at
        expires_at        → approvals.expires_at (UTC ISO 8601)
        token_id          → 内存中 token id(uuid4,可能与 event_id 关联)
        state             → "PENDING" / "CONFIRMED" / "EXPIRED" / "REJECTED"

    `token_id` 与 `event_id` 概念分离:同一 `event_id` 可多次 issue token
    (例如被拒后重发),但 `token_id` 必须唯一。
    """

    qualified_name: str
    event_id: str
    token_id: str
    confirmed_by: Optional[str]
    confirmed_at: Optional[str]
    issued_at: str
    expires_at: str
    state: str = "PENDING"  # PENDING / CONFIRMED / EXPIRED / REJECTED

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "event_id": self.event_id,
            "token_id": self.token_id,
            "confirmed_by": self.confirmed_by,
            "confirmed_at": self.confirmed_at,
            "issued_at": self.issued_at,
            "expires_at": self.expires_at,
            "state": self.state,
        }

    def is_expired(self, now: Optional[datetime] = None) -> bool:
        """判断 token 是否过期(now 默认 UTC 当前时间)。"""
        if not self.expires_at:
            return False
        try:
            expires = datetime.fromisoformat(self.expires_at.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            return False
        current = now or datetime.now(timezone.utc)
        # 比较时统一为带 tzinfo 的 UTC
        if expires.tzinfo is None:
            expires = expires.replace(tzinfo=timezone.utc)
        return current >= expires


# ---------------------------------------------------------------------------
# ApprovalBackend Protocol —— 与持久层解耦(Task 11 已建表)
# ---------------------------------------------------------------------------


class ApprovalBackend(Protocol):
    """持久化 backend 接口 —— CLI/API 确认写盘契约。

    默认实现: `InMemoryApprovalBackend`(单元测试用);Task 11+
    接入 `SQLAlchemyApprovalBackend`(复用 `approvals` 表)。
    """

    def append(self, token: ConfirmationToken) -> None:
        """写入一条确认记录;`(qn, event_id)` 已存在则抛 IntegrityError。"""
        ...

    def fetch(
        self, qualified_name: str, event_id: str
    ) -> Optional[ConfirmationToken]:
        """按 `(qn, event_id)` 取最近一条;不存在返回 None。"""
        ...


class InMemoryApprovalBackend:
    """内存实现 —— 默认 fallback,测试用。

    线程安全:`threading.Lock` 串行化 append/fetch。
    `(qn, event_id)` 唯一性:append 时查 in-memory dict。
    """

    def __init__(self) -> None:
        self._store: Dict[tuple, ConfirmationToken] = {}
        self._lock = threading.Lock()

    def append(self, token: ConfirmationToken) -> None:
        with self._lock:
            key = (token.qualified_name, token.event_id)
            if key in self._store:
                raise ConfigChangeException(
                    action=f"append approval for {token.qualified_name}",
                    code=ErrorCode.CONFIRM_CONFLICT,
                    properties={
                        "qualified_name": token.qualified_name,
                        "event_id": token.event_id,
                        "reason": "duplicate_approval",
                        "existing_tid": self._store[key].token_id,
                    },
                )
            self._store[key] = token

    def fetch(
        self, qualified_name: str, event_id: str
    ) -> Optional[ConfirmationToken]:
        with self._lock:
            return self._store.get((qualified_name, event_id))

    def clear(self) -> None:
        with self._lock:
            self._store.clear()


# 全局默认 backend + 切换接口(线程安全)
_default_backend: Optional[ApprovalBackend] = None
_default_backend_lock = threading.Lock()


def get_default_backend() -> ApprovalBackend:
    """获取默认 approval backend —— 首次调用时懒初始化 InMemoryApprovalBackend。"""
    global _default_backend
    with _default_backend_lock:
        if _default_backend is None:
            _default_backend = InMemoryApprovalBackend()
        return _default_backend


def set_default_backend(backend: ApprovalBackend) -> None:
    """切换默认 approval backend —— Task 11+ 接入 SQLAlchemy 时使用。"""
    global _default_backend
    with _default_backend_lock:
        _default_backend = backend


def reset_default_backend() -> None:
    """重置为新空 InMemoryApprovalBackend —— 测试隔离用。"""
    global _default_backend
    with _default_backend_lock:
        _default_backend = InMemoryApprovalBackend()


# ---------------------------------------------------------------------------
# ConfirmStage —— 人工确认阶段深度版
# ---------------------------------------------------------------------------


def _utc_now_iso() -> str:
    """返回 UTC ISO 8601 字符串(以 'Z' 结尾,与 spec.md 一致)。"""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class ConfirmStage:
    """人工确认阶段深度版 —— 状态锁 + 并发互斥 + token 生命周期。

    与骨架版 `stages_skeleton.py::ConfirmStage` 接口对齐:
    - `start()` / `execute(item)` / `disconnect()` —— 治理管线接口
    - `last_token_id` —— 最近一次成功的 token id

    新增 API(深度版独有):
    - `issue_token(item, event_id, user=None)` —— 发证(对应 dryrun 之后)
    - `confirm(item, event_id, token_id, user)` —— 消费 token 推 APPLIED
    - `reject(item, event_id, token_id, user)` —— 消费 token 推 REVOKED
    - `lock_for(item, event_id)` —— 上下文管理器,锁 (qn, event_id)
    - `audit_hook` —— 状态推进回调(可选;Task 12 注入 audit_log 写盘)

    ## 不变量

    - `execute(item)` 仅校验 item.state == AWAITING_CONFIRM(不推进状态);
      状态推进由 `confirm()` / `reject()` 显式触发(避免管线自动 confirm)
    - `confirm()` 调用 `_advance_via_service()` 走 `state_machine.advance()`
      单一入口
    - `confirm()` 同一 `(qn, event_id)` 重复调用 → CONFIRM_CONFLICT
    - `confirm()` token 已过期 → CONFIRM_TOKEN_EXPIRED
    - `confirm()` user 为空 → CONFIRM_USER_MISSING
    """

    def __init__(
        self,
        name: str = "confirm",
        *,
        audit_hook: Optional[Callable[[ConfigItem, Dict[str, Any]], None]] = None,
        backend: Optional[ApprovalBackend] = None,
        token_ttl_seconds: int = 3600,
    ) -> None:
        self.name = name
        self._audit_hook = audit_hook
        self._backend: ApprovalBackend = backend if backend is not None else get_default_backend()
        self._token_ttl_seconds = token_ttl_seconds

        # 进程内并发锁:每对 (qn, event_id) 一把
        self._locks: Dict[tuple, threading.Lock] = {}
        self._locks_meta_lock = threading.Lock()

        # 阶段生命周期状态(对齐 PipelineStage 基类)
        self._started = False
        self._disconnected = False
        self.last_token_id: Optional[str] = None
        self.last_confirmed_at: Optional[str] = None

    # ---- 生命周期(对齐 PipelineStage) ----

    def start(self) -> None:
        """初始化阶段;幂等。允许 disconnect→start 循环(refresh 场景)。"""
        self._disconnected = False  # 与 engine_host.refresh 模板一致:重连时复位
        if self._started:
            return
        self._started = True
        _LOGGER.info("confirm stage '%s' started (backend=%s)", self.name, type(self._backend).__name__)

    def disconnect(self) -> None:
        """释放资源;幂等。允许 start→disconnect→start 循环(refresh 场景)。"""
        if self._disconnected:
            return
        self._disconnected = True
        _LOGGER.info("confirm stage '%s' disconnected", self.name)

    def _ensure_started(self) -> None:
        if not self._started:
            raise ConfigChangeException(
                action=f"execute confirm stage '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"stage": self.name, "reason": "not_started"},
            )

    # ---- execute(item) —— 治理管线接口(状态校验,不推进) ----

    def execute(self, item: ConfigItem) -> None:
        """治理管线接口:校验 item 处于 AWAITING_CONFIRM。

        **不推进状态** —— 状态推进由 `confirm()` / `reject()` 显式触发。
        此方法仅校验上游管线已把状态推进到 AWAITING_CONFIRM,否则抛
        CONFIRM_NOT_PENDING。
        """
        from his_config_governance.domain.state_machine import ConfigState

        self._ensure_started()
        if item.state != ConfigState.AWAITING_CONFIRM:
            raise ConfigChangeException(
                action=f"confirm stage on {item.kind.value} item",
                code=ErrorCode.CONFIRM_NOT_PENDING,
                properties={
                    "qualified_name": item.qualified_name,
                    "current_state": item.state.value,
                    "expected": "AWAITING_CONFIRM",
                },
            )

    # ---- 并发锁 ----

    def _get_lock(self, qualified_name: str, event_id: str) -> threading.Lock:
        """获取或创建 (qn, event_id) 对应的进程内锁。"""
        key = (qualified_name, event_id)
        with self._locks_meta_lock:
            lock = self._locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._locks[key] = lock
            return lock

    def lock_for(self, qualified_name: str, event_id: str) -> threading.Lock:
        """对外暴露锁 —— 单元测试 / 高级用法可手动锁定。

        一般用法:用 `with stage.lock_for(qn, eid):` 包裹关键段。
        """
        return self._get_lock(qualified_name, event_id)

    # ---- 发证 / 消费 token ----

    def issue_token(
        self,
        item: ConfigItem,
        event_id: Optional[str] = None,
        *,
        user: Optional[str] = None,
    ) -> ConfirmationToken:
        """发证 —— 在 AWAITING_CONFIRM 状态之后签发一个 ConfirmationToken。

        Args:
            item: 当前 ConfigItem(必须 state == AWAITING_CONFIRM)。
            event_id: 关联的事件 id(留空则生成 uuid4)。
            user: 当前操作者(可空 —— 仅写入 token,真实 confirm 时再填)。

        Returns:
            ConfirmationToken(state=PENDING)。

        Raises:
            ConfigChangeException: 状态不在 AWAITING_CONFIRM(CONFIRM_NOT_PENDING)。
        """
        from his_config_governance.domain.state_machine import ConfigState

        self._ensure_started()
        if item.state != ConfigState.AWAITING_CONFIRM:
            raise ConfigChangeException(
                action="issue confirmation token",
                code=ErrorCode.CONFIRM_NOT_PENDING,
                properties={
                    "qualified_name": item.qualified_name,
                    "current_state": item.state.value,
                    "expected": "AWAITING_CONFIRM",
                },
            )
        eid = event_id or str(uuid.uuid4())
        token_id = str(uuid.uuid4())
        issued_at = _utc_now_iso()
        expires_at_dt = datetime.now(timezone.utc) + timedelta(seconds=self._token_ttl_seconds)
        expires_at = expires_at_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        token = ConfirmationToken(
            qualified_name=item.qualified_name,
            event_id=eid,
            token_id=token_id,
            confirmed_by=user,
            confirmed_at=None,
            issued_at=issued_at,
            expires_at=expires_at,
            state="PENDING",
        )
        # 持久化(同一 qn+event_id 重复发证抛 CONFIRM_CONFLICT)
        self._backend.append(token)
        self.last_token_id = token_id
        return token

    def confirm(
        self,
        item: ConfigItem,
        event_id: str,
        token_id: str,
        user: str,
    ) -> ConfigItem:
        """消费 token 推进状态 AWAITING_CONFIRM → APPLIED。

        Args:
            item: 当前 ConfigItem(必须 state == AWAITING_CONFIRM)。
            event_id: 关联的事件 id。
            token_id: 发证时返回的 token_id。
            user: 确认操作者(非空字符串)。

        Returns:
            推进后的 ConfigItem(state=APPLIED)。

        Raises:
            ConfigChangeException:
              - CONFIRM_USER_MISSING(user 为空)
              - CONFIRM_NOT_PENDING(状态不在 AWAITING_CONFIRM)
              - CONFIRM_TOKEN_EXPIRED(token 已过期)
              - CONFIRM_CONFLICT(并发 confirm / token 不存在 / token_id 不匹配)
        """
        from his_config_governance.domain.state_machine import (
            ConfigState,
            advance,
        )

        self._ensure_started()
        if not user or not user.strip():
            raise ConfigChangeException(
                action="confirm change",
                code=ErrorCode.CONFIRM_USER_MISSING,
                properties={
                    "qualified_name": item.qualified_name,
                    "event_id": event_id,
                    "token_id": token_id,
                },
            )
        if item.state != ConfigState.AWAITING_CONFIRM:
            raise ConfigChangeException(
                action="confirm change",
                code=ErrorCode.CONFIRM_NOT_PENDING,
                properties={
                    "qualified_name": item.qualified_name,
                    "current_state": item.state.value,
                    "expected": "AWAITING_CONFIRM",
                    "event_id": event_id,
                },
            )

        with self.lock_for(item.qualified_name, event_id):
            existing = self._backend.fetch(item.qualified_name, event_id)
            if existing is None:
                raise ConfigChangeException(
                    action="confirm change",
                    code=ErrorCode.CONFIRM_CONFLICT,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": event_id,
                        "reason": "token_not_found",
                    },
                )
            if existing.token_id != token_id:
                raise ConfigChangeException(
                    action="confirm change",
                    code=ErrorCode.CONFIRM_CONFLICT,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": event_id,
                        "reason": "token_id_mismatch",
                        "expected_tid": token_id,
                        "actual_tid": existing.token_id,
                    },
                )
            if existing.state == "CONFIRMED":
                # 同一 token 二次消费 → 视为 conflict(幂等但不静默)
                raise ConfigChangeException(
                    action="confirm change",
                    code=ErrorCode.CONFIRM_CONFLICT,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": event_id,
                        "reason": "already_confirmed",
                        "confirmed_by": existing.confirmed_by,
                        "confirmed_at": existing.confirmed_at,
                    },
                )
            if existing.is_expired():
                raise ConfigChangeException(
                    action="confirm change",
                    code=ErrorCode.CONFIRM_TOKEN_EXPIRED,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": event_id,
                        "token_id": token_id,
                        "expires_at": existing.expires_at,
                    },
                )

            # 推进状态 + 写持久层 + 写审计
            try:
                new_state = advance(item.state, ConfigState.APPLIED)
            except Exception as exc:
                if isinstance(exc, ConfigChangeException):
                    raise
                raise ConfigChangeException(
                    action="confirm change (advance state)",
                    code=ErrorCode.INTERNAL_ERROR,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": event_id,
                    },
                    caused_by=exc,
                ) from exc

            confirmed_at = _utc_now_iso()
            updated_token = ConfirmationToken(
                qualified_name=existing.qualified_name,
                event_id=existing.event_id,
                token_id=existing.token_id,
                confirmed_by=user,
                confirmed_at=confirmed_at,
                issued_at=existing.issued_at,
                expires_at=existing.expires_at,
                state="CONFIRMED",
            )
            # 写持久层(append 在 in-memory backend 会冲突 —— 用 fetch-then-update 模式)
            # InMemory backend 没有 update;改用 _store 直接覆盖
            if isinstance(self._backend, InMemoryApprovalBackend):
                # 直接覆盖:同 (qn, event_id) 不再 append
                with self._backend._lock:  # noqa: SLF001 - 测试可控
                    key = (existing.qualified_name, existing.event_id)
                    self._backend._store[key] = updated_token  # noqa: SLF001
            else:
                # 其他 backend:由 backend 自身实现 update 接口或允许 append 重写
                try:
                    self._backend.append(updated_token)
                except ConfigChangeException:
                    # 已存在 → 直接覆盖(SQLAlchemy backend 应暴露 update_or_create)
                    if hasattr(self._backend, "update_or_create"):
                        self._backend.update_or_create(updated_token)  # type: ignore[attr-defined]
                    else:
                        raise

            new_item = item.with_state(new_state)
            self.last_token_id = token_id
            self.last_confirmed_at = confirmed_at

            # 审计 hook(可选;Task 12 注入 audit_log.write_audit)
            if self._audit_hook is not None:
                try:
                    self._audit_hook(
                        new_item,
                        {
                            "event": "confirmation",
                            "token_id": token_id,
                            "event_id": event_id,
                            "confirmed_by": user,
                            "confirmed_at": confirmed_at,
                            "from_state": item.state.value,
                            "to_state": new_state.value,
                        },
                    )
                except Exception as exc:  # pragma: no cover - 兜底
                    _LOGGER.warning("audit hook failed during confirm: %s", exc)

            return new_item

    def reject(
        self,
        item: ConfigItem,
        event_id: str,
        token_id: str,
        user: str,
        reason: Optional[str] = None,
    ) -> ConfigItem:
        """拒绝 confirm —— 状态 AWAITING_CONFIRM → REVOKED。

        与 `confirm()` 接口对称;用于物价员/医保办发现问题时手动撤销。
        """
        from his_config_governance.domain.state_machine import (
            ConfigState,
            advance,
        )

        self._ensure_started()
        if not user or not user.strip():
            raise ConfigChangeException(
                action="reject change",
                code=ErrorCode.CONFIRM_USER_MISSING,
                properties={
                    "qualified_name": item.qualified_name,
                    "event_id": event_id,
                },
            )
        if item.state != ConfigState.AWAITING_CONFIRM:
            raise ConfigChangeException(
                action="reject change",
                code=ErrorCode.CONFIRM_NOT_PENDING,
                properties={
                    "qualified_name": item.qualified_name,
                    "current_state": item.state.value,
                    "expected": "AWAITING_CONFIRM",
                    "event_id": event_id,
                },
            )

        with self.lock_for(item.qualified_name, event_id):
            existing = self._backend.fetch(item.qualified_name, event_id)
            if existing is None or existing.token_id != token_id:
                raise ConfigChangeException(
                    action="reject change",
                    code=ErrorCode.CONFIRM_CONFLICT,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": event_id,
                        "reason": "token_not_found_or_mismatch",
                    },
                )

            new_state = advance(item.state, ConfigState.REVOKED)
            updated_token = ConfirmationToken(
                qualified_name=existing.qualified_name,
                event_id=existing.event_id,
                token_id=existing.token_id,
                confirmed_by=user,
                confirmed_at=_utc_now_iso(),
                issued_at=existing.issued_at,
                expires_at=existing.expires_at,
                state="REJECTED",
            )
            if isinstance(self._backend, InMemoryApprovalBackend):
                with self._backend._lock:  # noqa: SLF001
                    key = (existing.qualified_name, existing.event_id)
                    self._backend._store[key] = updated_token  # noqa: SLF001
            elif hasattr(self._backend, "update_or_create"):
                self._backend.update_or_create(updated_token)  # type: ignore[attr-defined]
            else:
                self._backend.append(updated_token)

            new_item = item.with_state(new_state)
            if self._audit_hook is not None:
                try:
                    self._audit_hook(
                        new_item,
                        {
                            "event": "confirmation_rejected",
                            "token_id": token_id,
                            "event_id": event_id,
                            "rejected_by": user,
                            "reason": reason,
                            "from_state": item.state.value,
                            "to_state": new_state.value,
                        },
                    )
                except Exception as exc:  # pragma: no cover
                    _LOGGER.warning("audit hook failed during reject: %s", exc)
            return new_item

    # ---- 高级属性 ----

    @property
    def backend(self) -> ApprovalBackend:
        return self._backend

    @property
    def is_started(self) -> bool:
        return self._started

    @property
    def is_disconnected(self) -> bool:
        return self._disconnected


__all__ = [
    "ConfirmationToken",
    "ApprovalBackend",
    "InMemoryApprovalBackend",
    "get_default_backend",
    "set_default_backend",
    "reset_default_backend",
    "ConfirmStage",
]
