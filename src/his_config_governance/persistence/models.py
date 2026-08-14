"""持久层 —— SQLAlchemy declarative 五张表。

## 设计目标

- **5 张表**:`config_items` / `config_changes` / `audit_entries` /
  `approvals` / `dry_runs` —— 与 spec.md「持久化」维度一致。
- **`ConfigItem.qualified_name` 是持久 stable id**:PK,跨子系统匹配键。
- **`AuditEntry.event_id` 是审计链主键**:uuid4,unique;`parent_event_id` 链接。
- **payload 类字段用 JSON**:跨方言兼容(SQLite/Postgres 都可);Postgres 下
  走 JSONB,SQLite 下走 TEXT(JSON-as-text)。
- **可被 `alembic upgrade head` 迁移**:本模块是 single source of truth,
  首次 revision 在 `migrations/versions/` 下生成 5 张表。

## 与其他模块的关系

- `audit/audit_log.py` 通过 `AuditLogBackend` Protocol 接入;
  Task 11 提供 `SQLAlchemyAuditLogBackend` 实现,把 `AuditEntry` dataclass
  映射到 `audit_entries` 表。
- `pipeline/stages/apply.py` 的 `ApplyResult` 持久化由后续 task 接入本表。
- `pipeline/stages/dryrun.py` 的 `DryRunResult` 持久化由后续 task 接入。
- `pipeline/stages/confirm.py` 的 `ConfirmationToken` 持久化由后续 task 接入。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Optional

from sqlalchemy import (
    JSON,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def _utc_now() -> datetime:
    """返回带 tzinfo 的 UTC now（datetime 列需要）。"""
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    """所有持久化模型的声明基类。"""


# --- 1. ConfigItem -----------------------------------------------------------


class ConfigItemORM(Base):
    """HIS 配置类资产实例 —— 治理管线流过的核心实体。

    - `qualified_name`:持久 stable id;跨子系统匹配键;registry/dedup 用。
    - `kind`:`HisConfigItemKind` 枚举值(字符串)。
    - `state`:`ConfigState` 枚举值(字符串);由 `advance()` 单一入口推进。
    - `payload`:业务字段 dict;JSON 序列化。
    """

    __tablename__ = "config_items"

    qualified_name: Mapped[str] = mapped_column(String(255), primary_key=True)
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    state: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    payload: Mapped[Dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, onupdate=_utc_now
    )

    changes: Mapped[list["ConfigChangeORM"]] = relationship(
        back_populates="config_item", cascade="all, delete-orphan"
    )
    audit_entries: Mapped[list["AuditEntryORM"]] = relationship(
        back_populates="config_item", cascade="all, delete-orphan"
    )
    approvals: Mapped[list["ApprovalORM"]] = relationship(
        back_populates="config_item", cascade="all, delete-orphan"
    )
    dry_runs: Mapped[list["DryRunORM"]] = relationship(
        back_populates="config_item", cascade="all, delete-orphan"
    )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "qualified_name": self.qualified_name,
            "kind": self.kind,
            "state": self.state,
            "payload": dict(self.payload) if self.payload else {},
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


# --- 2. ConfigChange ---------------------------------------------------------


class ConfigChangeORM(Base):
    """配置项变更事件 —— 监督器 / 管线推进时写一条。

    同一 `qualified_name` 可有多条;`event_id` 唯一。
    """

    __tablename__ = "config_changes"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    qualified_name: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("config_items.qualified_name", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    event_id: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    before_state: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    after_state: Mapped[str] = mapped_column(String(32), nullable=False)
    payload_before: Mapped[Optional[Dict[str, Any]]] = mapped_column(JSON, nullable=True)
    payload_after: Mapped[Optional[Dict[str, Any]]] = mapped_column(JSON, nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, index=True
    )

    config_item: Mapped["ConfigItemORM"] = relationship(back_populates="changes")

    __table_args__ = (
        Index("ix_config_changes_qn_occurred", "qualified_name", "occurred_at"),
    )


# --- 3. AuditEntry -----------------------------------------------------------


class AuditEntryORM(Base):
    """审计链条目 —— 与 `audit/audit_log.py` 中的 `AuditEntry` dataclass 1:1 映射。

    - `event_id`:uuid4 字符串,审计链主键,unique。
    - `parent_event_id`:上一条 event_id,可空(链头)。
    - `message_id`:`HIS-CC-NNNN` 编号,索引。
    - `properties`:上下文属性(已脱敏),JSON。
    """

    __tablename__ = "audit_entries"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    parent_event_id: Mapped[Optional[str]] = mapped_column(
        String(64), nullable=True, index=True
    )
    qualified_name: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("config_items.qualified_name", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    message_id: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    system_action: Mapped[str] = mapped_column(Text, nullable=False)
    user_action: Mapped[str] = mapped_column(Text, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, index=True
    )
    properties: Mapped[Dict[str, Any]] = mapped_column(
        JSON, nullable=False, default=dict
    )

    config_item: Mapped["ConfigItemORM"] = relationship(back_populates="audit_entries")

    __table_args__ = (
        Index("ix_audit_entries_qn_occurred", "qualified_name", "occurred_at"),
    )


# --- 4. Approval -------------------------------------------------------------


class ApprovalORM(Base):
    """人工确认记录 —— `AWAITING_CONFIRM` → APPLIED 的审批轨迹。

    `qualified_name + event_id` 唯一;并发 confirm 时第二个请求收到
    IntegrityError → 转 409 Conflict。
    """

    __tablename__ = "approvals"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    qualified_name: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("config_items.qualified_name", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    event_id: Mapped[str] = mapped_column(String(64), nullable=False)
    confirmed_by: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    confirmed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    expires_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    issued_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now
    )

    config_item: Mapped["ConfigItemORM"] = relationship(back_populates="approvals")

    __table_args__ = (
        UniqueConstraint(
            "qualified_name", "event_id", name="uq_approvals_qn_event"
        ),
    )


# --- 5. DryRun ---------------------------------------------------------------


class DryRunORM(Base):
    """对账模拟结果 —— `dryrun` 阶段落表;幂等键 `(qualified_name + event_id)`。

    - `simulated_response`:试拉一次目标系统的响应(JSON)。
    - `diff_summary`:与本地 payload 的差异摘要(JSON)。
    - `rollback_plan`:回滚步骤草稿(TEXT)。
    """

    __tablename__ = "dry_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    qualified_name: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("config_items.qualified_name", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    event_id: Mapped[str] = mapped_column(String(64), nullable=False)
    simulated_response: Mapped[Dict[str, Any]] = mapped_column(
        JSON, nullable=False, default=dict
    )
    diff_summary: Mapped[Dict[str, Any]] = mapped_column(
        JSON, nullable=False, default=dict
    )
    rollback_plan: Mapped[str] = mapped_column(Text, nullable=False, default="")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utc_now, index=True
    )

    config_item: Mapped["ConfigItemORM"] = relationship(back_populates="dry_runs")

    __table_args__ = (
        UniqueConstraint(
            "qualified_name", "event_id", name="uq_dry_runs_qn_event"
        ),
    )


__all__ = [
    "Base",
    "ConfigItemORM",
    "ConfigChangeORM",
    "AuditEntryORM",
    "ApprovalORM",
    "DryRunORM",
]