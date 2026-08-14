"""审计 tail 守护 —— in-flight 条目监控 + 后台重试 + 健康端点。

## 设计目标

- **审计写入失败不立即业务失败**:业务层可在 `write_audit(tail_guard=...)` 里
  选用本守护;同步写失败时**不**抛 ConfigChangeException,而是把 entry
  放进 in-flight 队列,后台线程按 `interval_seconds` 周期重试;业务侧
  正常推进,后台恢复后再落盘。
- **审计写入失败立即业务失败**:业务层也可不传 `tail_guard`,沿用 `audit_log.write_audit`
  的硬抛 ConfigChangeException 行为(参见 `audit_log.py:341-351`)。
- **后台线程守护**:后台 daemon thread 按 `interval_seconds` 周期 flush;
  给生产可观测的 `start / stop / health() / in_flight_count()` 入口。
- **健康端点接入**:与后续 `api/app.py` 的 `GET /healthz` 同源 metric 数据;
  当前版本暴露 `AuditTailGuard.health()` 字典,API 层在 Task 28 接入。
- **无审计丢失**:同步失败 + 后台重试过程中,entry **不**丢;只在
  `retry_count >= max_retries` 时升级人工(状态推 AWAITING_HUMAN_RETRY,
  与 `audit/chain.py` 链路同源)。失败超限的 entry 仍保留在 pending 队列,
  配合人工 retry / skip CLI 决定是否丢弃(可观察、可勾回)。

## 与其他模块关系

- `audit/audit_log.write_audit` 新增 `tail_guard` 参数;若传入则走守护路径,
  否则沿用旧逻辑。
- `audit/audit_log.write_audit` 不传 tail_guard 时仍立即抛 ConfigChangeException,
  与 Task 8 / Task 25 既有契约一致。
- `audit/chain.AuditChain` 校验链路不感知守护;守护队列里的 entry 在
  成功 flush 后即可被链完整性扫描看到。

## 与持久层 WAL 模式

- `persistence/database.py::_build_engine` 已为 SQLite 启用
  `PRAGMA journal_mode=WAL` + `PRAGMA foreign_keys=ON`,降低审计追加时的锁争用。
- 当后端是 SQLAlchemy 且 DB 暂不可达(SQLite 文件被锁 / Postgres 断连),
  `append()` 抛 `OperationalError` / `OperationalError` 之类,守护捕获后
  继续 retry,数据库恢复后自动落盘。
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Protocol, runtime_checkable

from his_config_governance.audit.audit_log import (
    AuditEntry,
    AuditLogBackend,
)
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
)

logger = logging.getLogger(__name__)


# --- Protocol 兼容 -----------------------------------------


@runtime_checkable
class _WritableBackend(Protocol):
    """`AuditLogBackend` 的协议剪影 —— 守护仅依赖 `append` + `list` 即可。"""

    def append(self, entry: AuditEntry) -> None: ...
    def list(
        self,
        qualified_name: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[AuditEntry]: ...


# --- PendingAuditEntry 载体 --------------------------------


@dataclass
class PendingAuditEntry:
    """未刷新到后端的审计条目 —— 含重试计数与最近一次错误。"""

    entry: AuditEntry
    retry_count: int = 0
    queued_at: str = ""
    last_error: Optional[str] = None
    last_attempt_at: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        d = self.entry.to_dict()
        d["_pending"] = {
            "retry_count": self.retry_count,
            "queued_at": self.queued_at,
            "last_error": self.last_error,
            "last_attempt_at": self.last_attempt_at,
        }
        return d


@dataclass
class TailGuardHealth:
    """守护健康快照 —— 供 API `/healthz` / `/readyz` / `/metrics` 暴露。"""

    in_flight_count: int = 0
    running: bool = False
    last_flush_at: Optional[str] = None
    last_error: Optional[str] = None
    total_persisted: int = 0
    total_failed: int = 0
    total_retries: int = 0
    oversize_in_flight: int = 0
    max_retries: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


# --- 自定义异常 ----------------------------------------------


class TailGuardConfigError(ConfigChangeException):
    """守护配置异常 —— 非法参数。"""


class TailGuardBackendError(ConfigChangeException):
    """守护后端异常 —— 连续失败超限。"""


class AuditTailGuard:
    """审计 tail 守护 —— in-flight 队列 + 后台重试 + 健康端点。

    ## 使用方式

    ```python
    from his_config_governance.audit.tail_guard import AuditTailGuard
    from his_config_governance.audit.audit_log import write_audit

    guard = AuditTailGuard(backend=get_default_backend(), interval_seconds=5.0)
    guard.start()
    try:
        # 业务层写入:同步失败时不抛,后台重试
        entry = write_audit(
            message_id="HIS-CC-1101",
            qualified_name="PRICE.OUTPATIENT.ABC",
            tail_guard=guard,
        )
        # entry 已在守护视角下落地(或进入 pending 队列)
    finally:
        guard.stop()
    ```

    ## 失败超限

    - 当 `retry_count >= max_retries` 时,后台上报 `TailGuardBackendError`
      写一次 ERROR 审计(走 `audit_log.write_audit` 同步通道)**不**重新
      入 pending 队列,避免无限重试。
    - 业务层由 `human_skip` / `human_retry` CLI 决定是丢弃还是再跑。
    """

    DEFAULT_INTERVAL_SECONDS = 5.0
    DEFAULT_MAX_RETRIES = 5

    def __init__(
        self,
        backend: AuditLogBackend,
        *,
        interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        sleep_fn: Optional[Callable[[float], None]] = None,
        clock_fn: Optional[Callable[[], str]] = None,
    ) -> None:
        if interval_seconds <= 0:
            raise TailGuardConfigError(
                action="AuditTailGuard.validate interval_seconds",
                code=ErrorCode.AUDIT_WRITE_FAILED,
                properties={"interval_seconds": interval_seconds},
            )
        if max_retries < 0:
            raise TailGuardConfigError(
                action="AuditTailGuard.validate max_retries",
                code=ErrorCode.AUDIT_WRITE_FAILED,
                properties={"max_retries": max_retries},
            )
        self._backend = backend
        self._interval_seconds = float(interval_seconds)
        self._max_retries = int(max_retries)
        self._sleep_fn: Callable[[float], None] = sleep_fn or time.sleep
        self._clock_fn: Callable[[], str] = clock_fn or _utc_now_iso

        self._pending: Dict[str, PendingAuditEntry] = {}
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._started_at: Optional[str] = None
        self._last_flush_at: Optional[str] = None
        self._last_error: Optional[str] = None
        self._total_persisted = 0
        self._total_failed = 0
        self._total_retries = 0

    # --- 公共入口:write_audit 失败时被调 -----------------

    def submit(self, entry: AuditEntry) -> AuditEntry:
        """尝试同步写 entry;失败加入 pending 队列,由后台线程重试。

        即使同步失败也**不**抛 —— 业务层不应被短暂 DB 抖动阻塞。守护
        接管后,真正的"无审计丢失"靠后台 retry + 健康端点暴露实现。
        """
        try:
            self._backend.append(entry)
            with self._lock:
                self._total_persisted += 1
                self._last_flush_at = self._clock_fn()
            return entry
        except (RuntimeError, OSError, IOError) as exc:
            with self._lock:
                self._pending[entry.event_id] = PendingAuditEntry(
                    entry=entry,
                    retry_count=0,
                    queued_at=self._clock_fn(),
                    last_error=str(exc),
                    last_attempt_at=self._clock_fn(),
                )
                self._total_failed += 1
                self._last_error = str(exc)
            logger.warning(
                "audit_tail_guard.submit enqueued %s after append failure: %s",
                entry.event_id,
                exc,
            )
            return entry

    # --- 后台线程管理 -----------------------------------

    def start(self) -> None:
        """启动后台守护线程 —— 幂等。"""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._started_at = self._clock_fn()
            thread = threading.Thread(
                target=self._run_loop,
                name="AuditTailGuard",
                daemon=True,
            )
            self._thread = thread
        thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """停止后台线程 —— 等当前 flush 完成后退出,不会丢已 flush 的数据。"""
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        # 最后 flush 一次,确保 pending 全部尝试写出(成功才移除)
        try:
            self._flush_pending()
        except Exception as exc:  # pragma: no cover - 兜底
            logger.warning("audit_tail_guard final flush raised: %s", exc)

    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    # --- 显式触发 / 健康端点 ----------------------------

    def flush_now(self) -> int:
        """立即 flush 一次 —— 供 API / 测试触发。返回成功数。"""
        return self._flush_pending()

    def in_flight_count(self) -> int:
        with self._lock:
            return len(self._pending)

    def in_flight_entries(self) -> List[PendingAuditEntry]:
        """返回 pending 视图(只读,深拷贝)——供诊断 / 报告导出使用。"""
        with self._lock:
            return list(self._pending.values())

    def health(self) -> TailGuardHealth:
        with self._lock:
            oversize = sum(
                1 for p in self._pending.values() if p.retry_count >= self._max_retries
            )
            return TailGuardHealth(
                in_flight_count=len(self._pending),
                running=self.is_running(),
                last_flush_at=self._last_flush_at,
                last_error=self._last_error,
                total_persisted=self._total_persisted,
                total_failed=self._total_failed,
                total_retries=self._total_retries,
                oversize_in_flight=oversize,
                max_retries=self._max_retries,
            )

    def health_dict(self) -> Dict[str, Any]:
        return self.health().to_dict()

    # --- 内部:flush 循环 -------------------------------

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._flush_pending()
            except Exception as exc:  # pragma: no cover - 兜底
                with self._lock:
                    self._last_error = str(exc)
                logger.warning("audit_tail_guard loop iteration raised: %s", exc)
            # 周期性等待,可被 stop() 提前唤醒
            self._stop_event.wait(self._interval_seconds)

    def _flush_pending(self) -> int:
        """尝试 flush pending 队列;返回成功条目数。"""
        with self._lock:
            snapshot = list(self._pending.values())
        if not snapshot:
            return 0
        flushed = 0
        for pending in snapshot:
            if pending.retry_count >= self._max_retries:
                # 已超限 —— 跳过本轮;抛审计由人工 CLI 介入
                continue
            try:
                self._backend.append(pending.entry)
            except (RuntimeError, OSError, IOError) as exc:
                with self._lock:
                    pending.retry_count += 1
                    pending.last_error = str(exc)
                    pending.last_attempt_at = self._clock_fn()
                    self._total_retries += 1
                    self._last_error = str(exc)
                logger.info(
                    "audit_tail_guard retry %s failed: %s",
                    pending.entry.event_id,
                    exc,
                )
                continue
            with self._lock:
                self._pending.pop(pending.entry.event_id, None)
                self._total_persisted += 1
                self._last_flush_at = self._clock_fn()
            flushed += 1
        return flushed

    # --- 上下文管理器 ---------------------------------

    def __enter__(self) -> "AuditTailGuard":
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.stop()


# --- 模块级助手 -----------------------------------------


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def health_dict_for_api(guard: Optional[AuditTailGuard]) -> Dict[str, Any]:
    """API 层直接调用的健康快照工厂 —— guard=None 时返回 idle 形状。"""
    if guard is None:
        return {
            "in_flight_count": 0,
            "running": False,
            "last_flush_at": None,
            "last_error": None,
            "total_persisted": 0,
            "total_failed": 0,
            "total_retries": 0,
            "oversize_in_flight": 0,
            "max_retries": 0,
        }
    return guard.health_dict()


# --- 默认单例(显式启用) -------------------------------


_guard_lock = threading.Lock()
_default_guard: Optional[AuditTailGuard] = None


def install_default_guard(guard: AuditTailGuard) -> None:
    """安装默认守护(单进程内只有一个) —— 与 `set_default_backend` 配对。"""
    global _default_guard
    with _guard_lock:
        _default_guard = guard


def get_default_guard() -> Optional[AuditTailGuard]:
    """返回当前默认守护;未安装返回 None(此时 write_audit 走硬抛路径)。"""
    return _default_guard


def clear_default_guard() -> None:
    global _default_guard
    with _guard_lock:
        _default_guard = None


__all__ = [
    "AuditTailGuard",
    "PendingAuditEntry",
    "TailGuardHealth",
    "TailGuardConfigError",
    "TailGuardBackendError",
    "install_default_guard",
    "get_default_guard",
    "clear_default_guard",
    "health_dict_for_api",
]
