"""持久层 —— SQLAlchemy 模型 + 数据库引擎 + Alembic 迁移。

## 对外暴露

- **模型**:`Base` / `ConfigItemORM` / `ConfigChangeORM` / `AuditEntryORM` /
  `ApprovalORM` / `DryRunORM`(五张表)。
- **数据库**:`get_engine` / `get_session_factory` / `init_db` / `drop_db` /
  `session_scope` / `get_db_url` / `set_db_url`。
- **迁移**:`alembic upgrade head` 创建全部 5 张表;首次迁移由本目录的
  `migrations/` + `alembic.ini` 承载。

## 与其他模块的关系

- `audit/audit_log.py`:通过 `SQLAlchemyAuditLogBackend`(后续 task 接入)
  把 `AuditEntry` dataclass 写入 `audit_entries`。
- `pipeline/stages/`:apply / dryrun / confirm 阶段的 `Result` 持久化由
  后续 task 接入 `config_changes` / `dry_runs` / `approvals`。
"""

from __future__ import annotations

from his_config_governance.persistence.database import (
    drop_db,
    get_db_url,
    get_engine,
    get_session_factory,
    init_db,
    session_scope,
    set_db_url,
)
from his_config_governance.persistence.models import (
    ApprovalORM,
    AuditEntryORM,
    Base,
    ConfigChangeORM,
    ConfigItemORM,
    DryRunORM,
)

__all__ = [
    # 模型
    "Base",
    "ConfigItemORM",
    "ConfigChangeORM",
    "AuditEntryORM",
    "ApprovalORM",
    "DryRunORM",
    # 数据库
    "get_engine",
    "get_session_factory",
    "init_db",
    "drop_db",
    "session_scope",
    "get_db_url",
    "set_db_url",
]