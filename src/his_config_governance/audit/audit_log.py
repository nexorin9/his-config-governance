"""审计日志服务 —— `write_audit` / `tail_audit` / `export_audit_json`。

## 设计目标

- **写失败立即升 `ConfigChangeException`**:审计是飞检 / 医保拒付申诉的硬证据,
  写入失败一律 `ErrorCode.AUDIT_WRITE_FAILED`,**禁止**静默吞掉。
- **三入口职责分明**:
  - `write_audit(...)`:核心入口,任一管线阶段完成 / 异常 / 状态跃迁时调一次。
  - `tail_audit(limit, qualified_name=None)`:查看最近 N 条(默认全库)。
  - `export_audit_json(qualified_name, ...)`:按 `qualified_name` 导出全链,
    供 `report.py` 装配报告时消费。
- **后端可插拔**:`AuditLogBackend` Protocol,默认 `InMemoryAuditLogBackend`,
  Task 11 接入 SQLAlchemy 后可替换为 `SQLAlchemyAuditLogBackend`,业务层无感。
- **审计链完整性约束**:`messageId` 必须命中 `HisAuditCode` 目录或 `ErrorCode`
  目录之一(同编号空间);不命中拒绝写入。

## 与持久层关系

- 本模块默认内存后端,仅供单进程 / 单测使用。
- Task 11 接入 SQLAlchemy 时,新增 `SQLAlchemyAuditLogBackend` 实现
  `AuditLogBackend` Protocol,审计码写入由 `audit_log.write_audit` 透明切换。
"""

from __future__ import annotations

import json
import re
import threading
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Protocol, runtime_checkable

from his_config_governance.audit.audit_code import (
    HisAuditCode,
    HisAuditCodeCatalog,
    audit_code_for_message_id,
    assert_unique_codes,
)
from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
    Severity,
    redact,
)


# --- messageId 编号格式校验 ---------------------------------

_MESSAGE_ID_RE = re.compile(r"^HIS-CC-\d{4}$")


def _validate_message_id(message_id: str) -> None:
    """校验 messageId 格式 `HIS-CC-NNNN`,失败抛 ConfigChangeException。"""
    if not isinstance(message_id, str):
        raise ConfigChangeException(
            action="audit write_audit validate messageId",
            code=ErrorCode.AUDIT_WRITE_FAILED,
            properties={"actual_type": type(message_id).__name__},
        )
    if not _MESSAGE_ID_RE.match(message_id):
        raise ConfigChangeException(
            action="audit write_audit validate messageId format",
            code=ErrorCode.AUDIT_WRITE_FAILED,
            properties={"message_id": message_id, "expected_pattern": "HIS-CC-NNNN"},
        )


# --- 审计条目载体 -----------------------------------------


@dataclass(frozen=True)
class AuditEntry:
    """单条审计条目 —— 与开放元数据治理框架 AuditCode 五要素对齐 + 链式字段。

    - `event_id`:uuid4 字符串,本链主键。
    - `parent_event_id`:上一条 event_id,可空(链头)。
    - `qualified_name`:配置项稳定键,跨子系统匹配用。
    - `messageId`:`HIS-CC-NNNN` 编号,匹配 `HisAuditCode` 或 `ErrorCode`。
    - `severity`:枚举字符串,与 `messageId` 一致。
    - `message`:人类可读摘要。
    - `systemAction`:系统自动做了什么。
    - `userAction`:人工应该做什么。
    - `occurred_at`:UTC 时间,ISO 8601 字符串。
    - `properties`:上下文属性(已脱敏)。
    """

    event_id: str
    parent_event_id: Optional[str]
    qualified_name: str
    messageId: str
    severity: str
    message: str
    systemAction: str
    userAction: str
    occurred_at: str
    properties: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True)


# --- 后端 Protocol -----------------------------------------


@runtime_checkable
class AuditLogBackend(Protocol):
    """审计日志后端协议 —— Task 11 替换为 SQLAlchemy 实现。"""

    def append(self, entry: AuditEntry) -> None:
        """追加一条;若失败抛 RuntimeError(由 audit_log.write_audit 转 ConfigChangeException)。"""
        ...

    def list(
        self,
        qualified_name: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[AuditEntry]:
        """按 qualified_name 过滤;按时间升序;limit 截断(None=全部)。"""
        ...

    def exists_message_id(self, message_id: str) -> bool:
        """检查 messageId 是否已存在(用于跨条目唯一性校验)。"""
        ...

    def clear(self) -> None:
        """清空(仅测试用,生产后端无此方法)。"""
        ...


# --- 内存后端 -----------------------------------------


class InMemoryAuditLogBackend:
    """内存后端 —— 默认实现,线程安全;按 occurred_at 升序排列。"""

    def __init__(self) -> None:
        self._entries: List[AuditEntry] = []
        self._lock = threading.Lock()

    def append(self, entry: AuditEntry) -> None:
        with self._lock:
            self._entries.append(entry)

    def list(
        self,
        qualified_name: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[AuditEntry]:
        with self._lock:
            sorted_entries = sorted(self._entries, key=lambda e: e.occurred_at)
        if qualified_name is not None:
            sorted_entries = [e for e in sorted_entries if e.qualified_name == qualified_name]
        if limit is not None:
            sorted_entries = sorted_entries[:limit]
        return list(sorted_entries)

    def exists_message_id(self, message_id: str) -> bool:
        with self._lock:
            return any(e.messageId == message_id for e in self._entries)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)


# --- 全局默认后端(单进程内可替换) ---------------------


_default_backend: AuditLogBackend = InMemoryAuditLogBackend()
_backend_lock = threading.Lock()


def get_default_backend() -> AuditLogBackend:
    """获取当前默认后端(Task 11 接入 SQLAlchemy 时替换)。"""
    return _default_backend


def set_default_backend(backend: AuditLogBackend) -> None:
    """替换默认后端(线程安全)。主要用于测试与 Task 11 切换。"""
    global _default_backend
    with _backend_lock:
        _default_backend = backend


def reset_default_backend() -> None:
    """重置默认后端为内存实现(测试用)。"""
    global _default_backend
    with _backend_lock:
        _default_backend = InMemoryAuditLogBackend()


# --- write_audit / tail_audit / export_audit_json --------


def _utc_now_iso() -> str:
    """UTC ISO 8601 时间戳,带 `+00:00` 时区。"""
    return datetime.now(timezone.utc).isoformat()


def _resolve_severity(
    *,
    message_id: str,
    explicit_severity: Optional[str],
) -> str:
    """解析 severity 优先级:`HisAuditCode` 目录 > `ErrorCode` 目录 > 显式值 > `INFO`。"""
    if explicit_severity is not None:
        return explicit_severity
    catalog_entry = audit_code_for_message_id(message_id)
    if catalog_entry is not None:
        return catalog_entry.severity
    # 异常 ErrorCode 编号 —— ErrorCode.value 是 tuple,按 message_id 遍历
    for ec in ErrorCode:
        if ec.message_id == message_id:
            return ec.severity.value
    return Severity.INFO.value


def _resolve_message_fields(
    *,
    message_id: str,
    message: Optional[str],
    system_action: Optional[str],
    user_action: Optional[str],
) -> Dict[str, str]:
    """从 `HisAuditCode` 目录补全 message / systemAction / userAction。

    优先级:目录 > 显式值 > 兜底字符串。显式值非空时直接覆盖目录。
    """
    catalog_entry = audit_code_for_message_id(message_id)
    if catalog_entry is not None:
        out: Dict[str, str] = {
            "message": message or catalog_entry.message,
            "systemAction": system_action or catalog_entry.systemAction,
            "userAction": user_action or catalog_entry.userAction,
        }
        return out
    # 异常 ErrorCode 编号 —— 走 ErrorCode 摘要兜底
    # 注意:ErrorCode 是 enum 且 value 是 tuple,不能 `ErrorCode(message_id)` 反查;
    # 需要遍历找 message_id 匹配的成员。
    for ec in ErrorCode:
        if ec.message_id == message_id:
            return {
                "message": message or ec.summary,
                "systemAction": system_action or "抛 ConfigChangeException,FFDC 入审计",
                "userAction": user_action or "信息科检查 FFDC.reportedActionDescription",
            }
    return {
        "message": message or "",
        "systemAction": system_action or "",
        "userAction": user_action or "",
    }


def write_audit(
    message_id: str,
    qualified_name: str,
    *,
    parent_event_id: Optional[str] = None,
    severity: Optional[str] = None,
    message: Optional[str] = None,
    system_action: Optional[str] = None,
    user_action: Optional[str] = None,
    properties: Optional[Mapping[str, Any]] = None,
    backend: Optional[AuditLogBackend] = None,
    tail_guard: Optional[Any] = None,
) -> AuditEntry:
    """写入一条审计 —— 五要素齐 + 编号格式合法 + 后端写失败立即升异常。

    行为契约:
    1. `messageId` 必须匹配 `HIS-CC-NNNN`,否则抛 `ConfigChangeException`。
    2. 后端 `append` 失败(RuntimeError / IOError / OSError)立刻升
       `ConfigChangeException(code=ErrorCode.AUDIT_WRITE_FAILED)`。
    3. 五要素缺一不可:`message` / `systemAction` / `userAction` 缺失时
       优先从 `HisAuditCode` 目录补全;都无则视为写入失败。
    4. 敏感字段(`properties`)经 `redact` 脱敏后再持久化。
    5. 返回 `AuditEntry`,含新生成的 `event_id`(uuid4)。

    `tail_guard` 路径(TailGuardEnabled):
    - 当 `tail_guard` 参数被传入(或 `install_default_guard` 后通过
      `get_default_guard()` 隐式获取)且同步 `append` 失败时,**不**抛
      `ConfigChangeException`,而是把 entry 加入守护的 in-flight 队列,
      后台线程按 `interval_seconds` 周期重试。
    - 业务层选择透传路径:既能享受"无审计丢失",又能避免被短暂 DB 抖动阻塞。
    - 守护关闭 / 未安装时,fallback 到旧硬抛路径,行为不变。
    """
    # ---- 1. 编号格式校验 ----
    _validate_message_id(message_id)

    # ---- 1.5 审计链完整性校验 ----
    # 当 parent_event_id 非空时,必须指向已存在的 event_id;
    # Task 25 接入,防止孤儿事件污染审计链。
    from his_config_governance.audit.chain import AuditChain

    AuditChain(backend=backend).validate_new_event(
        qualified_name,
        parent_event_id=parent_event_id,
    )

    # ---- 2. 五要素补全 ----
    resolved = _resolve_message_fields(
        message_id=message_id,
        message=message,
        system_action=system_action,
        user_action=user_action,
    )

    missing = [k for k in ("message", "systemAction", "userAction") if not resolved[k]]
    if missing:
        raise ConfigChangeException(
            action="audit write_audit validate five fields",
            code=ErrorCode.AUDIT_WRITE_FAILED,
            properties={
                "message_id": message_id,
                "qualified_name": qualified_name,
                "missing_fields": missing,
            },
        )

    resolved_severity = _resolve_severity(
        message_id=message_id,
        explicit_severity=severity,
    )

    # ---- 3. 构造 entry(脱敏 properties) ----
    entry = AuditEntry(
        event_id=str(uuid.uuid4()),
        parent_event_id=parent_event_id,
        qualified_name=qualified_name,
        messageId=message_id,
        severity=resolved_severity,
        message=resolved["message"],
        systemAction=resolved["systemAction"],
        userAction=resolved["userAction"],
        occurred_at=_utc_now_iso(),
        properties=redact(dict(properties or {})),
    )

    # ---- 4. 写入后端(失败立即升异常 / 由 tail_guard 接管) ----
    target = backend if backend is not None else get_default_backend()

    # ---- 4.1 解析 tail_guard(显式 > 默认) ----
    active_guard = tail_guard
    if active_guard is None:
        try:
            from his_config_governance.audit.tail_guard import get_default_guard

            active_guard = get_default_guard()
        except ImportError:  # pragma: no cover - 守护模块不可导入时静默
            active_guard = None

    # ---- 4.2 守护路径:失败入 in-flight 队列,不抛 ----
    if active_guard is not None:
        try:
            return active_guard.submit(entry)
        except AttributeError:
            # 守护对象没有 `submit` —— 视为不兼容,走硬抛路径
            pass

    # ---- 4.3 硬抛路径(Task 8 / Task 25 既有契约) ----
    try:
        target.append(entry)
    except (RuntimeError, OSError, IOError) as exc:
        raise ConfigChangeException(
            action="audit write_audit append to backend",
            code=ErrorCode.AUDIT_WRITE_FAILED,
            properties={
                "message_id": message_id,
                "qualified_name": qualified_name,
                "backend_type": type(target).__name__,
            },
            caused_by=exc,
        ) from exc

    # ---- 5. 指标累加(Task 28:健康/就绪端点接入) ----
    # 失败抛异常时不累加;只对"成功 append"计数。
    # 失败传递 —— 由 tail_guard 接管时 count() 单独计算,这里不重复。
    try:
        from his_config_governance.observability.metrics import inc_audit_entries

        inc_audit_entries()
    except Exception:  # pragma: no cover - 指标失败不影响审计主路径
        pass

    return entry


def tail_audit(
    limit: int = 50,
    qualified_name: Optional[str] = None,
    backend: Optional[AuditLogBackend] = None,
) -> List[AuditEntry]:
    """最近 N 条审计(默认 50)。"""
    if limit < 1:
        raise ConfigChangeException(
            action="audit tail_audit validate limit",
            code=ErrorCode.AUDIT_WRITE_FAILED,
            properties={"limit": limit},
        )
    target = backend if backend is not None else get_default_backend()
    all_entries = target.list(qualified_name=None)
    if qualified_name is not None:
        all_entries = [e for e in all_entries if e.qualified_name == qualified_name]
    return all_entries[-limit:]


def export_audit_json(
    qualified_name: str,
    *,
    backend: Optional[AuditLogBackend] = None,
) -> str:
    """按 qualified_name 导出审计链为 JSON 字符串(给 `report.py` 装配)。

    返回结构:
    ```json
    {
      "qualified_name": "PRICE.OUTPATIENT.ABC",
      "exported_at": "2026-08-14T...+00:00",
      "entry_count": 7,
      "entries": [<AuditEntry dict>, ...]
    }
    ```
    """
    target = backend if backend is not None else get_default_backend()
    entries = target.list(qualified_name=qualified_name)
    payload = {
        "qualified_name": qualified_name,
        "exported_at": _utc_now_iso(),
        "entry_count": len(entries),
        "entries": [e.to_dict() for e in entries],
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)


def get_audit_chain(
    qualified_name: str,
    *,
    backend: Optional[AuditLogBackend] = None,
) -> List[AuditEntry]:
    """按 qualified_name 拉整条审计链(供 report 与 FFDC 自检使用)。"""
    target = backend if backend is not None else get_default_backend()
    return target.list(qualified_name=qualified_name)


# --- 启动期自检 -----------------------------------------


def startup_self_check() -> None:
    """服务启动时调一次 —— 校验 `HisAuditCode` 目录无 messageId 重复。

    失败抛 `ConfigChangeException(ErrorCode.AUDIT_WRITE_FAILED)`(目录坏了,
    任何审计写入都会失败,服务不该启动)。
    """
    try:
        assert_unique_codes()
    except ValueError as exc:
        raise ConfigChangeException(
            action="audit startup_self_check assert_unique_codes",
            code=ErrorCode.AUDIT_WRITE_FAILED,
            properties={"reason": "duplicate_messageId"},
            caused_by=exc,
        ) from exc
