"""持久层 —— 数据库引擎 + Session + 初始化。

## 设计目标

- **`init_db` / `get_session`**:统一入口;上下文管理保证 session 关闭。
- **引擎可插拔**:`DB_URL` 默认 `sqlite:///<cwd>/data/governance.db`;支持
  Postgres/MySQL,只换 `DB_URL` 不动代码。
- **WAL 模式**:SQLite 打开 `journal_mode=WAL` 提升并发写,审计链场景需要
  大量追加,WAL 模式降低锁争用。
- **测试替身**:`SQLAlchemyAuditLogBackend` 通过本模块的 `session_scope`
  拿 session,无需再造一个引擎管理。

## 注入

- `DB_URL`:环境变量;测试可通过 `set_db_url()` 切到内存库。
- `init_db()`:建表(幂等);`drop_db()`:测试清理。
"""

from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from typing import Iterator, Optional

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from his_config_governance.persistence.models import Base


# 默认 SQLite 路径 — 项目子目录下的 data/governance.db
_DEFAULT_SQLITE_PATH = "data/governance.db"
_DEFAULT_SQLITE_URL = f"sqlite:///{_DEFAULT_SQLITE_PATH}"


_engine_lock = threading.Lock()
_engine: Optional[Engine] = None
_session_factory: Optional[sessionmaker] = None


def get_db_url() -> str:
    """读取 `DB_URL` 环境变量;默认 SQLite 路径。"""
    return os.environ.get("DB_URL", _DEFAULT_SQLITE_URL)


def set_db_url(url: str) -> None:
    """设置 `DB_URL`;同时清空全局 engine,下次 `get_engine()` 重建。

    主要给测试用 —— 切到 `sqlite:///:memory:` 或临时库。
    """
    os.environ["DB_URL"] = url
    _reset_engine()


def _reset_engine() -> None:
    global _engine, _session_factory
    with _engine_lock:
        _engine = None
        _session_factory = None


def _build_engine(url: str) -> Engine:
    """构造 SQLAlchemy engine;SQLite 时开 WAL + foreign_keys。"""
    connect_args: dict = {}
    if url.startswith("sqlite"):
        connect_args["check_same_thread"] = False

    engine = create_engine(
        url,
        connect_args=connect_args,
        future=True,
        pool_pre_ping=True,
    )

    if url.startswith("sqlite"):

        @event.listens_for(engine, "connect")
        def _enable_sqlite_pragmas(dbapi_connection, _):  # noqa: ANN001
            cursor = dbapi_connection.cursor()
            try:
                cursor.execute("PRAGMA journal_mode=WAL")
                cursor.execute("PRAGMA foreign_keys=ON")
            finally:
                cursor.close()

    return engine


def get_engine() -> Engine:
    """返回全局单例 engine;按 `DB_URL` 懒构造。"""
    global _engine, _session_factory
    if _engine is not None:
        return _engine
    with _engine_lock:
        if _engine is None:
            url = get_db_url()
            _engine = _build_engine(url)
            _session_factory = sessionmaker(
                bind=_engine, autoflush=False, expire_on_commit=False
            )
    return _engine


def get_session_factory() -> sessionmaker:
    """返回全局单例 sessionmaker;按 `DB_URL` 懒构造。"""
    if _session_factory is None:
        get_engine()
    assert _session_factory is not None
    return _session_factory


def init_db() -> Engine:
    """建表(幂等);返回 engine。"""
    engine = get_engine()
    Base.metadata.create_all(engine)
    return engine


def drop_db() -> None:
    """删所有表 —— 仅供测试清理;生产禁用。"""
    engine = get_engine()
    Base.metadata.drop_all(engine)


@contextmanager
def session_scope() -> Iterator[Session]:
    """事务化 session 上下文;commit/rollback 由上下文统一管。

    - 成功:commit。
    - 失败:rollback 后重抛。
    - 用法:`with session_scope() as s: s.add(...)`
    """
    factory = get_session_factory()
    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


__all__ = [
    "get_db_url",
    "set_db_url",
    "get_engine",
    "get_session_factory",
    "init_db",
    "drop_db",
    "session_scope",
]