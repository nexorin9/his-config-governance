"""Alembic 环境 —— 从 `persistence.database.get_db_url()` 注入数据库连接。

## 设计目标

- **单数据源**:不重复定义 `sqlalchemy.url`;读 `DB_URL` 环境变量,缺省走
  `data/governance.db`(同 `persistence.database`)。
- **模型可见**:`target_metadata = Base.metadata`,迁移能基于 ORM 模型
  自动生成(后续 task 加字段时 `alembic revision --autogenerate` 可用)。
- **事务边界**:与 `persistence.database.session_scope` 保持一致;失败
  rollback。

## 运行

```
# 项目根目录
alembic upgrade head              # 应用全部迁移
alembic downgrade base            # 回滚
alembic revision --autogenerate -m "add foo column"   # 自动生成新迁移
```
"""

from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from his_config_governance.persistence.database import get_db_url
from his_config_governance.persistence.models import Base


config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _override_sqlalchemy_url() -> None:
    """从 `get_db_url()` 注入到 alembic config —— 避免硬编码。"""
    config.set_main_option("sqlalchemy.url", get_db_url())


def run_migrations_offline() -> None:
    """离线模式 —— 仅生成 SQL,不连库。"""
    _override_sqlalchemy_url()
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """在线模式 —— 连真实库应用迁移。"""
    _override_sqlalchemy_url()

    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            render_as_batch=connection.dialect.name == "sqlite",
        )

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()