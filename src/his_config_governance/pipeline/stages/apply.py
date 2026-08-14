"""回写阶段深度版 —— 幂等写 + 指数退避重试 + 失败升级。

## 源产品对照（spec.md → ## 开源对照 → 回写引擎）

源仓库 `CatalogTargetManager` 的 `audit-tries` 机制在 catalog target 失败后多次重试，
并在 retry 耗尽后把状态置 FAILED；本模块把同样的"重试 + 升级"模式落到
`ApplyStage`:幂等键 `(qualified_name + event_id)` + 指数退避 (`2^attempt + jitter`)
+ `FailureReason` 分类 + 权限错误立即升级 + 持久化幂等层。

## 模块拆解

| 组件                    | 作用                                                |
| ----------------------- | --------------------------------------------------- |
| `FailureReason`         | 失败原因枚举（NETWORK_ERROR / SCHEMA / PERMISSION） |
| `ApplyBackend` Protocol | 写接口抽象（stub_client / real_client 之一）        |
| `WriteResult`           | 写接口返回值（success / written_at / reason）       |
| `ApplyStore` Protocol   | 幂等持久化层（同一 (qn, event_id) 第二次命中返旧）  |
| `InMemoryApplyStore`    | 默认内存实现（线程安全）                            |
| `ApplyResult`           | 完整结果载体（含 cached / failure_reason）          |
| `ApplyStage`            | 阶段类：幂等检查 → 写 → 重试 → 升级                 |

## 与 `pipeline/stages.py` 的关系

- 骨架版 `ApplyStage` 在 `stages_skeleton.py` —— 仅接外部 `applier` 回调,失败简化为
  `APPLY_RETRY_EXHAUSTED`。
- **本模块** 提供**深度版** `ApplyStage` —— 自带 FailureReason 分类 + 权限错误
  立即升级 + 退避重试 + 幂等键 + 持久化层；与骨架版同形 (start/execute/disconnect + last_result)。
- `pipeline/stages/__init__.py` 通过别名把本模块的 `ApplyStage` / `ApplyResult` 覆盖到
  `pipeline.stages` 命名空间。

## 异常与审计

- 网络故障 / 5xx  → `ErrorCode.APPLY_NETWORK_ERROR` + 按 RetryPolicy 退避重试。
- Schema 不匹配   → `ErrorCode.APPLY_SCHEMA_MISMATCH` + **不重试**(配置错误,重试无意义)。
- 权限错误 4xx    → `ErrorCode.APPLY_PERMISSION_DENIED` + **不重试**(认证错误,重试无意义)。
- 其它未知错误    → `ErrorCode.APPLY_NETWORK_ERROR` + 默认重试。
- 重试耗尽        → `ErrorCode.APPLY_RETRY_EXHAUSTED` + FFDC 含 attempts / last_failure_reason。
- 幂等键命中      → 返回 cached ApplyResult,**不重写**。
- 持久化失败      → `ErrorCode.AUDIT_WRITE_FAILED`(BLOCKER)。

## 幂等性

- 同一 `(qualified_name, event_id)` 第二次调用直接返回已记录的 `written_at`,
  不再调 backend 写入;ApplyResult.cached=True 标记命中。
- 持久化层 `ApplyStore` 抽象:测试用内存实现,生产替换为 SQLAlchemy-backed。
- 骨架版 `ApplyResult` 已含 `retry_count` / `success` / `failure_reason` 字段,
  深度版新增 `cached` / `last_attempt_at` / `escalated` 字段;向后兼容旧调用。
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    Optional,
    Protocol,
    Tuple,
)

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
)

# 复用 supervisor 模块的退避策略
from his_config_governance.supervisor.retry import RetryPolicy, backoff_delay

# 避免循环导入:从骨架子模块直接导入基类 + 兼容 dataclass
from his_config_governance.pipeline.stages.stages_skeleton import (
    ApplyResult as _SkeletonApplyResult,
    PipelineStage,
)

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 失败原因枚举
# ---------------------------------------------------------------------------


class FailureReason(str, Enum):
    """回写失败原因枚举。

    4 类按"是否值得重试"分两组:
    - **可重试**: NETWORK_ERROR / UNKNOWN(瞬时故障,经验上 retry 有效)
    - **不可重试**: SCHEMA_MISMATCH / PERMISSION_DENIED(配置/认证错误,retry 无意义)

    用于 ApplyResult.failure_reason / FFDC.reportedActionDescription 字段,
    便于审计阶段按 retryable 维度检索。
    """

    NETWORK_ERROR = "NETWORK_ERROR"
    SCHEMA_MISMATCH = "SCHEMA_MISMATCH"
    PERMISSION_DENIED = "PERMISSION_DENIED"
    UNKNOWN = "UNKNOWN"

    @property
    def is_retryable(self) -> bool:
        """是否值得重试 —— 用于 ApplyStage 决定是否进入退避循环。"""
        return self in (FailureReason.NETWORK_ERROR, FailureReason.UNKNOWN)


# ---------------------------------------------------------------------------
# 写接口 Protocol 注入点
# ---------------------------------------------------------------------------


class ApplyBackend(Protocol):
    """回写后端 Protocol —— 真实接口形状(stub_client / real_client 之一)。

    三个 write_* 方法对应 HisConfigItemKind 四类中的三类(PRICE / MAPPING / INTERFACE);
    BUNDLE 通常拆解为多条 PRICE 写入,本协议不单独暴露。

    返回 `WriteResult`:成功时 success=True + written_at;失败时 success=False +
    failure_reason + error_message(failure_reason 用于 ApplyStage 决定 retry 策略)。
    """

    def write_price_item(
        self, item_code: str, payload: Dict[str, Any], event_id: str
    ) -> "WriteResult": ...

    def write_mapping_item(
        self, his_code: str, payload: Dict[str, Any], event_id: str
    ) -> "WriteResult": ...

    def write_interface(
        self, interface_id: str, payload: Dict[str, Any], event_id: str
    ) -> "WriteResult": ...


@dataclass(frozen=True)
class WriteResult:
    """回写接口返回值。

    Attributes:
        success: 是否成功写入。
        written_at: 服务端确认的写入时间(ISO8601);失败时为 None。
        failure_reason: 失败类别(联网/Schema/权限/未知);成功时为 None。
        error_message: 失败时的服务侧错误信息;成功时为 None。
    """

    success: bool
    written_at: Optional[str] = None
    failure_reason: Optional[FailureReason] = None
    error_message: Optional[str] = None

    @classmethod
    def ok(cls, written_at: str) -> "WriteResult":
        """构造成功结果。"""
        return cls(success=True, written_at=written_at)

    @classmethod
    def fail(
        cls,
        reason: FailureReason,
        message: str = "",
    ) -> "WriteResult":
        """构造失败结果。"""
        return cls(
            success=False,
            written_at=None,
            failure_reason=reason,
            error_message=message,
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "success": self.success,
            "written_at": self.written_at,
            "failure_reason": self.failure_reason.value if self.failure_reason else None,
            "error_message": self.error_message,
        }


# ---------------------------------------------------------------------------
# 幂等持久化层
# ---------------------------------------------------------------------------


class ApplyStore(Protocol):
    """幂等持久化层 Protocol。

    两个方法:
    - `get_written_at(qn, event_id)` —— 幂等查:命中返旧 written_at + payload_hash,
      未命中返 None。
    - `record_applied(qn, event_id, written_at, payload_hash)` —— 幂等写:同一 (qn,
      event_id) 第二次调用视为已存在,覆写或忽略均可(默认忽略)。

    测试用 `InMemoryApplyStore`;生产可替换为 `SQLAlchemyApplyStore`。
    """

    def get_written_at(
        self, qualified_name: str, event_id: str
    ) -> Optional[Tuple[str, str]]: ...

    def record_applied(
        self,
        qualified_name: str,
        event_id: str,
        written_at: str,
        payload_hash: str,
    ) -> None: ...


@dataclass
class _IdempotencyRecord:
    """内存中一条 idempotency 记录。"""

    qualified_name: str
    event_id: str
    written_at: str
    payload_hash: str
    recorded_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class InMemoryApplyStore:
    """线程安全的内存幂等持久化层(默认实现)。

    用途:测试 / 单进程;生产替换为 SQLAlchemy backed。
    """

    def __init__(self) -> None:
        import threading

        self._records = {}
        self._lock = threading.Lock()

    def get_written_at(
        self, qualified_name: str, event_id: str
    ) -> Optional[Tuple[str, str]]:
        """命中返 (written_at, payload_hash);未命中返 None。"""
        with self._lock:
            rec = self._records.get((qualified_name, event_id))
            if rec is None:
                return None
            return (rec.written_at, rec.payload_hash)

    def record_applied(
        self,
        qualified_name: str,
        event_id: str,
        written_at: str,
        payload_hash: str,
    ) -> None:
        """记录一次写入;同一 (qn, event_id) 第二次调用直接覆写(幂等安全)。"""
        with self._lock:
            self._records[(qualified_name, event_id)] = _IdempotencyRecord(
                qualified_name=qualified_name,
                event_id=event_id,
                written_at=written_at,
                payload_hash=payload_hash,
            )

    def __len__(self) -> int:
        with self._lock:
            return len(self._records)

    def __bool__(self) -> bool:
        """始终为 True —— 避免 `store or get_default_store()` 误判空 store。

        Python 默认在 `bool(obj)` 上下文会先调 `__len__`,空容器被断为 False;
        此处显式固定 True,确保 `self._apply_store or get_default_store()` 选
        真实 store 而不是默认替身。"""
        return True

    def clear(self) -> None:
        """清空全部记录(测试用)。"""
        with self._lock:
            self._records.clear()


# 模块级默认 store 切换接口(参考 ApprovalBackend 模式)
_default_store: Optional[ApplyStore] = None


def get_default_store() -> ApplyStore:
    """获取默认幂等持久化层(惰性创建 InMemory)。"""
    global _default_store
    if _default_store is None:
        _default_store = InMemoryApplyStore()
    return _default_store


def set_default_store(store: ApplyStore) -> None:
    """设置默认幂等持久化层(生产可注入 SQLAlchemy 实现)。"""
    global _default_store
    _default_store = store


def reset_default_store() -> None:
    """重置默认 store 为 None(下一次 get 时重建 InMemory)。"""
    global _default_store
    _default_store = None


def payload_hash(payload: Dict[str, Any]) -> str:
    """对 payload 做稳定哈希(用于幂等键碰撞检测)。

    按 JSON 序列化(键字典序)+ sha256;保证同样 payload 永远生成同样 hash。
    """
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# ApplyResult 深度版(与骨架版 dataclass 同名;通过 __init__.py 覆盖)
# ---------------------------------------------------------------------------


@dataclass
class ApplyResult:
    """回写完整结果(深度版)。

    字段含义:
    - `qualified_name` / `event_id`:幂等键。
    - `written_at`:服务端确认的写入时间(ISO8601);失败时为 None。
    - `retry_count`:实际重试次数(0 = 一次成功;最大 = retry_policy.max_attempts - 1)。
    - `success`:是否成功写入。
    - `failure_reason`:失败类别(枚举);成功时为 None。
    - `error_message`:最后一次失败的错误信息;成功时为 None。
    - `cached`:True 表示幂等键命中已有记录(不重写)。skeleton 版缺此字段。
    - `last_attempt_at`:最后一次尝试的时间戳(ISO8601);用于审计追溯。
    - `escalated`:True 表示已升级人工(权限错误 / 重试耗尽)。
    - `attempts`:尝试时间线 [(attempt_idx, error_message 或 None)];调试用。
    """

    qualified_name: str
    event_id: str
    written_at: Optional[str] = None
    retry_count: int = 0
    success: bool = True
    failure_reason: Optional[FailureReason] = None
    error_message: Optional[str] = None
    cached: bool = False
    last_attempt_at: Optional[str] = None
    escalated: bool = False
    attempts: list = field(default_factory=list)

    def __post_init__(self) -> None:
        # 保持与骨架版 dataclass 的字段兼容性
        if isinstance(self.failure_reason, str):
            # 允许字符串字面量(如 "NETWORK_ERROR")自动转枚举
            try:
                self.failure_reason = FailureReason(self.failure_reason)
            except ValueError:
                self.failure_reason = FailureReason.UNKNOWN

    @property
    def is_idempotent_hit(self) -> bool:
        """是否命中幂等键(语义 alias)。"""
        return self.cached

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "event_id": self.event_id,
            "written_at": self.written_at,
            "retry_count": self.retry_count,
            "success": self.success,
            "failure_reason": self.failure_reason.value if self.failure_reason else None,
            "error_message": self.error_message,
            "cached": self.cached,
            "last_attempt_at": self.last_attempt_at,
            "escalated": self.escalated,
            "attempts": list(self.attempts),
        }


# ---------------------------------------------------------------------------
# ApplyStage 深度版
# ---------------------------------------------------------------------------


class ApplyStage(PipelineStage):
    """回写阶段深度版 —— 幂等 + 重试 + 升级。

    与骨架版区别:
    - 骨架版接收外部 `applier` 回调,失败简化为 APPLY_RETRY_EXHAUSTED。
    - 深度版自带:
      * FailureReason 分类(权限/Schema 错误**不重试**)
      * 指数退避重试(默认 RetryPolicy 3 次,2^attempt + 抖动)
      * 幂等键 `(qualified_name + event_id)` 持久化层
      * 第二次调用命中幂等直接返回 cached(不重写)
      * 重试耗尽升级人工(FFDC 包含 attempts / last_failure_reason)

    加载策略:
    - 默认 `backend=None` 时行为与骨架版完全一致(返回空 ApplyResult)。
    - 启用:`ApplyStage(backend=stub_backend, enable_write=True)`。
    - 启用持久化:`ApplyStage(backend=stub_backend, enable_write=True,
      apply_store=InMemoryApplyStore(), enable_persist=True)`。
    """

    def __init__(
        self,
        name: str = "apply",
        *,
        # ---- 深度版核心依赖 ----
        backend: Optional[ApplyBackend] = None,
        apply_store: Optional[ApplyStore] = None,
        retry_policy: Optional[RetryPolicy] = None,
        # ---- 兼容骨架版签名 (Task 5 旧调用) ----
        applier: Optional[Callable[[ConfigItem], Any]] = None,
        # ---- 深度校验开关 ----
        enable_write: bool = False,
        enable_persist: bool = False,
        # ---- 测试注入 ----
        sleep: Optional[Callable[[float], None]] = None,
        on_failure: Optional[Callable[[int, BaseException], None]] = None,
    ) -> None:
        super().__init__(name=name)
        self._backend = backend
        self._apply_store = apply_store
        self._retry_policy = retry_policy or RetryPolicy()
        self._legacy_applier = applier
        self._enable_write = enable_write or backend is not None
        self._enable_persist = enable_persist
        self._sleep = sleep if sleep is not None else time.sleep
        self._on_failure = on_failure
        # 结果
        self.last_result: Optional[Dict[str, Any]] = None
        self.last_apply_result: Optional[ApplyResult] = None

    # ---- 生命周期 ----

    def start(self) -> None:
        if self._started and not self._disconnected:
            return
        # 深度版:支持 engine_host 的 disconnect → start 热重载语义
        self._started = True
        self._disconnected = False
        _LOGGER.info("apply stage '%s' started", self.name)

    def disconnect(self) -> None:
        if self._disconnected:
            return
        super().disconnect()
        # 深度版:重置 _started 标志,让 engine_host 的 refresh → start 流程
        # 能正确重新 init 这个 stage
        self._started = False

    def _ensure_started(self) -> None:
        """深版额外校验 disconnect —— disconnect 后不允许 execute。"""
        if not self._started:
            raise ConfigChangeException(
                action=f"execute stage '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"stage": self.name, "reason": "not_started"},
            )
        if self._disconnected:
            raise ConfigChangeException(
                action=f"execute stage '{self.name}'",
                code=ErrorCode.INTERNAL_ERROR,
                properties={"stage": self.name, "reason": "already_disconnected"},
            )

    # ---- 业务逻辑 ----

    def execute(self, item: ConfigItem) -> None:
        self._ensure_started()

        # ---- 兼容骨架版:若外部注入 applier 回调,走旧路径 ----
        if self._legacy_applier is not None:
            self._execute_legacy_applier(item)
            return

        # ---- 深度版:无 backend 配置 → 骨架版行为 ----
        if not self._enable_write or self._backend is None:
            self._execute_skeleton(item)
            return

        # ---- 深度版:幂等 + 重试 + 升级 ----
        self._execute_deep(item)

    def _execute_legacy_applier(self, item: ConfigItem) -> None:
        """骨架版 applier 回调路径。"""
        try:
            result = self._legacy_applier(item)
        except ConfigChangeException:
            raise
        except Exception as exc:
            raise ConfigChangeException(
                action=f"apply stage on {item.kind.value} item",
                code=ErrorCode.APPLY_NETWORK_ERROR,
                properties={"qualified_name": item.qualified_name},
                caused_by=exc,
            ) from exc

        if result is None:
            eid = str(uuid.uuid4())
            self.last_apply_result = ApplyResult(
                qualified_name=item.qualified_name,
                event_id=eid,
                written_at="1970-01-01T00:00:00Z",
                retry_count=0,
                success=True,
            )
            self.last_result = self.last_apply_result.to_dict()
            return

        if isinstance(result, ApplyResult):
            apply_result = result
        elif isinstance(result, _SkeletonApplyResult):
            apply_result = ApplyResult(
                qualified_name=result.qualified_name,
                event_id=result.event_id,
                written_at=result.written_at,
                retry_count=result.retry_count,
                success=result.success,
                failure_reason=(
                    FailureReason(result.failure_reason)
                    if isinstance(result.failure_reason, str)
                    else result.failure_reason
                ),
                error_message=result.failure_reason,
            )
        else:
            # 未知返回类型
            raise ConfigChangeException(
                action=f"apply stage on {item.kind.value} item",
                code=ErrorCode.INTERNAL_ERROR,
                properties={
                    "qualified_name": item.qualified_name,
                    "reason": "legacy_applier_returned_unknown_type",
                    "return_type": type(result).__name__,
                },
            )

        if not apply_result.success:
            raise ConfigChangeException(
                action=f"apply stage on {item.kind.value} item",
                code=ErrorCode.APPLY_RETRY_EXHAUSTED,
                properties={
                    "qualified_name": apply_result.qualified_name,
                    "event_id": apply_result.event_id,
                    "failure_reason": (
                        apply_result.failure_reason.value
                        if apply_result.failure_reason
                        else "UNKNOWN"
                    ),
                },
            )
        self.last_apply_result = apply_result
        self.last_result = apply_result.to_dict()

    def _execute_skeleton(self, item: ConfigItem) -> None:
        """无 backend:与骨架版行为一致 —— 返回 success 占位。"""
        eid = str(uuid.uuid4())
        self.last_apply_result = ApplyResult(
            qualified_name=item.qualified_name,
            event_id=eid,
            written_at="1970-01-01T00:00:00Z",
            retry_count=0,
            success=True,
        )
        self.last_result = self.last_apply_result.to_dict()
        _LOGGER.info(
            "apply stage on %s: no backend configured (skeleton)",
            item.qualified_name,
        )

    def _execute_deep(self, item: ConfigItem) -> None:
        """深度版主路径:幂等检查 → 写 → 重试 → 升级。"""
        eid = self._default_event_id_for(item)
        qhash = payload_hash(item.payload)

        # ---- 1. 幂等键检查 ----
        store = self._apply_store or get_default_store()
        existing = store.get_written_at(item.qualified_name, eid)
        if existing is not None:
            old_written_at, old_hash = existing
            if old_hash != qhash:
                # 幂等键命中但 payload 不一致 → 抛 APPLY_IDEMPOTENT_MISMATCH
                raise ConfigChangeException(
                    action=f"apply stage on {item.kind.value} item",
                    code=ErrorCode.APPLY_IDEMPOTENT_MISMATCH,
                    properties={
                        "qualified_name": item.qualified_name,
                        "event_id": eid,
                        "stored_hash": old_hash,
                        "current_hash": qhash,
                    },
                )
            # 命中 → 直接返回 cached
            self.last_apply_result = ApplyResult(
                qualified_name=item.qualified_name,
                event_id=eid,
                written_at=old_written_at,
                retry_count=0,
                success=True,
                cached=True,
                last_attempt_at=datetime.now(timezone.utc).isoformat(),
            )
            self.last_result = self.last_apply_result.to_dict()
            _LOGGER.info(
                "apply stage on %s: idempotent hit (qn=%s, eid=%s) → cached",
                item.qualified_name,
                item.qualified_name,
                eid,
            )
            return

        # ---- 2. 写 + 重试 ----
        attempts: list = []
        last_failure_reason: Optional[FailureReason] = None
        last_error_message: Optional[str] = None
        last_write_result: Optional[WriteResult] = None

        for attempt_idx in range(self._retry_policy.max_attempts):
            last_attempt_at = datetime.now(timezone.utc).isoformat()
            try:
                wr = self._do_write(item, eid)
            except ConfigChangeException:
                # backend 内部抛 ConfigChangeException → 视为权限/schema 不可重试
                raise
            except Exception as exc:
                # backend 自身抛出 → 视为网络/未知错误
                wr = WriteResult.fail(
                    reason=FailureReason.NETWORK_ERROR,
                    message=f"{type(exc).__name__}: {exc}",
                )

            if wr.success:
                attempts.append((attempt_idx, None))
                # ---- 3. 持久化(可选) ----
                if self._enable_persist:
                    try:
                        store.record_applied(
                            item.qualified_name,
                            eid,
                            wr.written_at or last_attempt_at,
                            qhash,
                        )
                    except ConfigChangeException:
                        raise
                    except Exception as exc:
                        raise ConfigChangeException(
                            action=f"apply stage persist on {item.kind.value} item",
                            code=ErrorCode.AUDIT_WRITE_FAILED,
                            properties={
                                "qualified_name": item.qualified_name,
                                "event_id": eid,
                            },
                            caused_by=exc,
                        ) from exc

                self.last_apply_result = ApplyResult(
                    qualified_name=item.qualified_name,
                    event_id=eid,
                    written_at=wr.written_at,
                    retry_count=attempt_idx,
                    success=True,
                    cached=False,
                    last_attempt_at=last_attempt_at,
                    escalated=False,
                    attempts=attempts,
                )
                self.last_result = self.last_apply_result.to_dict()
                return

            # 失败路径
            last_write_result = wr
            last_failure_reason = wr.failure_reason or FailureReason.UNKNOWN
            err = wr.error_message or "<no message>"
            attempts.append((attempt_idx, f"{last_failure_reason.value}: {err}"))
            last_error_message = err

            # 不可重试 → 立即升级
            if not last_failure_reason.is_retryable:
                _LOGGER.warning(
                    "apply non-retryable failure on %s: %s",
                    item.qualified_name,
                    last_failure_reason.value,
                )
                self._raise_non_retryable(
                    item,
                    eid,
                    last_failure_reason,
                    err,
                    attempt_idx + 1,
                )

            # 失败回调(审计/日志)
            if self._on_failure is not None:
                try:
                    self._on_failure(attempt_idx, _as_exception(last_failure_reason, err))
                except Exception:  # pragma: no cover
                    _LOGGER.warning("apply on_failure callback raised; ignored")

            # 最后一轮 → 落 retry_exhausted
            if attempt_idx + 1 >= self._retry_policy.max_attempts:
                break

            # 退避
            delay = backoff_delay(attempt_idx, self._retry_policy)
            self._sleep(delay)

        # ---- 4. 重试耗尽 → APPLY_RETRY_EXHAUSTED ----
        self._raise_retry_exhausted(
            item,
            eid,
            last_failure_reason or FailureReason.UNKNOWN,
            last_error_message,
            len(attempts),
            attempts,
        )

    # ---- 写操作分发 ----

    def _do_write(self, item: ConfigItem, event_id: str) -> WriteResult:
        """按 item.kind 分发到 backend.write_* 方法。"""
        # 期望 backend 满足 ApplyBackend Protocol;若 backend 不实现
        # 对应的 write_* 方法,AttributeError → 包成 NETWORK_ERROR。
        from his_config_governance.domain.config_item_kind import HisConfigItemKind

        try:
            if item.kind == HisConfigItemKind.PRICE:
                return self._backend.write_price_item(
                    item.qualified_name, dict(item.payload), event_id
                )
            if item.kind == HisConfigItemKind.MAPPING:
                return self._backend.write_mapping_item(
                    item.qualified_name, dict(item.payload), event_id
                )
            if item.kind == HisConfigItemKind.INTERFACE:
                return self._backend.write_interface(
                    item.qualified_name, dict(item.payload), event_id
                )
            if item.kind == HisConfigItemKind.BUNDLE:
                # BUNDLE 通常拆 PRICE 写入;此处保守按 NETWORK_ERROR 报告
                return WriteResult.fail(
                    reason=FailureReason.SCHEMA_MISMATCH,
                    message=(
                        f"BUNDLE 写入需业务层拆解为多条 PRICE;backend 暂不直接支持 "
                        f"qualified_name={item.qualified_name}"
                    ),
                )
        except AttributeError as exc:
            return WriteResult.fail(
                reason=FailureReason.NETWORK_ERROR,
                message=f"backend 缺方法 {exc}",
            )
        # 不应到达这里
        return WriteResult.fail(
            reason=FailureReason.UNKNOWN,
            message="unexpected branch",
        )

    # ---- 异常构造 ----

    def _raise_non_retryable(
        self,
        item: ConfigItem,
        event_id: str,
        reason: FailureReason,
        message: str,
        attempts: int,
    ) -> None:
        """不可重试失败立即升级(权限 / Schema)。"""
        if reason == FailureReason.PERMISSION_DENIED:
            code = ErrorCode.APPLY_PERMISSION_DENIED
        elif reason == FailureReason.SCHEMA_MISMATCH:
            code = ErrorCode.APPLY_SCHEMA_MISMATCH
        else:
            code = ErrorCode.APPLY_NETWORK_ERROR

        raise ConfigChangeException(
            action=f"apply stage on {item.kind.value} item",
            code=code,
            properties={
                "qualified_name": item.qualified_name,
                "event_id": event_id,
                "failure_reason": reason.value,
                "error_message": message,
                "attempts": attempts,
                "escalated": True,
            },
        )

    def _raise_retry_exhausted(
        self,
        item: ConfigItem,
        event_id: str,
        reason: FailureReason,
        message: str,
        attempts_total: int,
        attempts: list,
    ) -> None:
        """重试耗尽 → APPLY_RETRY_EXHAUSTED(BLOCKER)。"""
        raise ConfigChangeException(
            action=f"apply stage on {item.kind.value} item",
            code=ErrorCode.APPLY_RETRY_EXHAUSTED,
            properties={
                "qualified_name": item.qualified_name,
                "event_id": event_id,
                "failure_reason": reason.value,
                "error_message": message,
                "attempts": attempts_total,
                "max_attempts": self._retry_policy.max_attempts,
                "attempts_timeline": attempts,
                "escalated": True,
            },
        )

    # ---- 辅助 ----

    def _default_event_id_for(self, item: ConfigItem) -> str:
        """生成 default event_id(测试可注入)。"""
        return str(uuid.uuid4())


def _as_exception(reason: FailureReason, message: str) -> BaseException:
    """构造一个伪异常对象,用于 on_failure 回调(避免传播 Exception)。"""
    return RuntimeError(f"{reason.value}: {message}")


__all__ = [
    "FailureReason",
    "ApplyBackend",
    "WriteResult",
    "ApplyStore",
    "InMemoryApplyStore",
    "ApplyResult",
    "ApplyStage",
    "get_default_store",
    "set_default_store",
    "reset_default_store",
    "payload_hash",
]
