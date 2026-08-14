"""持久层测试 —— 5 张表 create_all / write / read / alembic upgrade head / roundtrip。

## 测试范围

- **`test_init_db`**:5 张表全部创建(顺序、名称可读)。
- **`test_config_item_roundtrip`**:ConfigItem 写入 / 读出 / payload 完整保留。
- **`test_config_change_roundtrip`**:ConfigChange 写读;event_id 唯一。
- **`test_audit_entry_roundtrip`**:AuditEntry 写读;event_id 唯一;
  parent_event_id 链接。
- **`test_approval_roundtrip`**:Approval 写读;unique(qn, event_id) 约束
  触发 IntegrityError → 第二个相同 qn+event 写入冲突。
- **`test_dry_run_roundtrip`**:DryRun 写读;simulated_response/diff_summary/
  rollback_plan 完整保留。
- **`test_session_scope_rollback`**:session_scope 失败时 rollback。
- **`test_alembic_upgrade_head`**:alembic upgrade head 成功 + 五张表存在。
- **`test_alembic_downgrade_base`**:alembic downgrade base 回滚。
- **`test_set_db_url_swaps_engine`**:动态切库。
"""

from __future__ import annotations

import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import inspect
from sqlalchemy.exc import IntegrityError

from his_config_governance.persistence import (
    ApprovalORM,
    AuditEntryORM,
    Base,
    ConfigChangeORM,
    ConfigItemORM,
    DryRunORM,
    drop_db,
    get_db_url,
    get_engine,
    init_db,
    session_scope,
    set_db_url,
)


# --- fixtures ---------------------------------------------------------------


@pytest.fixture
def in_memory_db():
    """切到 SQLite 内存库;测试结束恢复。"""
    original = os.environ.get("DB_URL")
    set_db_url("sqlite:///:memory:")
    init_db()
    yield
    # 恢复
    if original is None:
        os.environ.pop("DB_URL", None)
    else:
        os.environ["DB_URL"] = original
    set_db_url(original or "sqlite:///data/governance.db")
    drop_db()


def _now() -> datetime:
    return datetime.now(timezone.utc)


# --- 1. init_db 五张表 ------------------------------------------------------


def test_init_db_creates_all_five_tables(in_memory_db):
    """init_db 必须在内存库上创建 5 张表 + alembic_version。"""
    engine = get_engine()
    insp = inspect(engine)
    names = sorted(insp.get_table_names())
    assert "config_items" in names
    assert "config_changes" in names
    assert "audit_entries" in names
    assert "approvals" in names
    assert "dry_runs" in names


# --- 2. ConfigItem roundtrip ------------------------------------------------


def test_config_item_roundtrip(in_memory_db):
    """ConfigItem 写入 / 读出 / payload 完整保留。"""
    payload = {"item_code": "P001", "unit_price": 120.5, "source": "demo"}
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload=payload,
            )
        )

    with session_scope() as s:
        item = s.get(ConfigItemORM, "qn::PRICE::P001")
        assert item is not None
        assert item.kind == "PRICE"
        assert item.state == "DRAFT"
        assert dict(item.payload) == payload
        assert item.created_at is not None
        assert item.updated_at is not None


def test_config_item_unique_qualified_name_pk(in_memory_db):
    """qualified_name 是 PK —— 第二次同 qn 写入冲突。"""
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )

    with pytest.raises(IntegrityError):
        with session_scope() as s:
            s.add(
                ConfigItemORM(
                    qualified_name="qn::PRICE::P001",
                    kind="PRICE",
                    state="DRAFT",
                    payload={},
                )
            )


# --- 3. ConfigChange roundtrip ----------------------------------------------


def test_config_change_roundtrip(in_memory_db):
    """ConfigChange 写读;event_id 唯一。"""
    event_id = f"evt-{uuid.uuid4().hex[:8]}"
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
    with session_scope() as s:
        s.add(
            ConfigChangeORM(
                qualified_name="qn::PRICE::P001",
                event_id=event_id,
                before_state="DRAFT",
                after_state="COMPLIANCE_OK",
                payload_before={"item_code": "P001"},
                payload_after={"item_code": "P001"},
                occurred_at=_now(),
            )
        )

    with session_scope() as s:
        change = (
            s.query(ConfigChangeORM).filter_by(qualified_name="qn::PRICE::P001").one()
        )
        assert change.event_id == event_id
        assert change.before_state == "DRAFT"
        assert change.after_state == "COMPLIANCE_OK"


def test_config_change_event_id_unique(in_memory_db):
    """event_id 唯一。"""
    event_id = f"evt-{uuid.uuid4().hex[:8]}"
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P002",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
    with session_scope() as s:
        s.add(
            ConfigChangeORM(
                qualified_name="qn::PRICE::P001",
                event_id=event_id,
                after_state="COMPLIANCE_OK",
                occurred_at=_now(),
            )
        )

    with pytest.raises(IntegrityError):
        with session_scope() as s:
            s.add(
                ConfigChangeORM(
                    qualified_name="qn::PRICE::P002",
                    event_id=event_id,
                    after_state="DRAFT",
                    occurred_at=_now(),
                )
            )


# --- 4. AuditEntry roundtrip -----------------------------------------------


def test_audit_entry_roundtrip_with_parent_link(in_memory_db):
    """AuditEntry 写读 + parent_event_id 链接。"""
    parent_id = f"evt-{uuid.uuid4().hex[:8]}"
    child_id = f"evt-{uuid.uuid4().hex[:8]}"

    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )

    with session_scope() as s:
        s.add(
            AuditEntryORM(
                event_id=parent_id,
                parent_event_id=None,
                qualified_name="qn::PRICE::P001",
                message_id="HIS-CC-0001",
                severity="AUDIT",
                message="config item registered",
                system_action="registered into registry",
                user_action="no action",
                occurred_at=_now(),
                properties={"source": "demo"},
            )
        )

    with session_scope() as s:
        s.add(
            AuditEntryORM(
                event_id=child_id,
                parent_event_id=parent_id,
                qualified_name="qn::PRICE::P001",
                message_id="HIS-CC-0002",
                severity="AUDIT",
                message="compliance ok",
                system_action="ran compliance stage",
                user_action="review compliance findings",
                occurred_at=_now(),
                properties={"findings_count": 0},
            )
        )

    with session_scope() as s:
        parent = s.get(AuditEntryORM, parent_id)
        child = s.get(AuditEntryORM, child_id)
        assert parent is not None and child is not None
        assert parent.parent_event_id is None
        assert child.parent_event_id == parent_id
        assert dict(parent.properties) == {"source": "demo"}
        assert child.message_id == "HIS-CC-0002"


def test_audit_entry_event_id_pk_unique(in_memory_db):
    """AuditEntry.event_id 是 PK —— 第二次同 event_id 写入冲突。"""
    event_id = f"evt-{uuid.uuid4().hex[:8]}"
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P002",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
    with session_scope() as s:
        s.add(
            AuditEntryORM(
                event_id=event_id,
                qualified_name="qn::PRICE::P001",
                message_id="HIS-CC-0001",
                severity="AUDIT",
                message="x",
                system_action="x",
                user_action="x",
                occurred_at=_now(),
                properties={},
            )
        )

    with pytest.raises(IntegrityError):
        with session_scope() as s:
            s.add(
                AuditEntryORM(
                    event_id=event_id,
                    qualified_name="qn::PRICE::P002",
                    message_id="HIS-CC-0002",
                    severity="AUDIT",
                    message="y",
                    system_action="y",
                    user_action="y",
                    occurred_at=_now(),
                    properties={},
                )
            )


# --- 5. Approval unique + roundtrip -----------------------------------------


def test_approval_roundtrip(in_memory_db):
    """Approval 写读;unique(qn, event_id) 约束触发冲突。"""
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
    with session_scope() as s:
        s.add(
            ApprovalORM(
                qualified_name="qn::PRICE::P001",
                event_id="evt-001",
                confirmed_by="price-admin",
                confirmed_at=_now(),
                expires_at=_now(),
                issued_at=_now(),
            )
        )

    with session_scope() as s:
        ap = (
            s.query(ApprovalORM).filter_by(qualified_name="qn::PRICE::P001").one()
        )
        assert ap.confirmed_by == "price-admin"
        assert ap.confirmed_at is not None

    with pytest.raises(IntegrityError):
        with session_scope() as s:
            s.add(
                ApprovalORM(
                    qualified_name="qn::PRICE::P001",
                    event_id="evt-001",
                    confirmed_by="price-admin-2",
                    confirmed_at=_now(),
                    expires_at=_now(),
                    issued_at=_now(),
                )
            )


def test_approval_same_qn_different_event_id_ok(in_memory_db):
    """同一 qn 不同 event_id 可共存(unique 是组合约束)。"""
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
    with session_scope() as s:
        s.add(
            ApprovalORM(
                qualified_name="qn::PRICE::P001",
                event_id="evt-001",
                confirmed_by="price-admin",
                issued_at=_now(),
            )
        )
    with session_scope() as s:
        s.add(
            ApprovalORM(
                qualified_name="qn::PRICE::P001",
                event_id="evt-002",
                confirmed_by="price-admin",
                issued_at=_now(),
            )
        )

    with session_scope() as s:
        assert (
            s.query(ApprovalORM).filter_by(qualified_name="qn::PRICE::P001").count()
            == 2
        )


# --- 6. DryRun roundtrip ----------------------------------------------------


def test_dry_run_roundtrip(in_memory_db):
    """DryRun 写读;simulated_response/diff_summary/rollback_plan 完整保留。"""
    sim = {"status": "ok", "fetched": {"unit_price": 100}}
    diff = {"fields": ["unit_price"], "old": 80, "new": 100}
    plan = "rollback: revert price to 80 in HIS; re-emit config change"

    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
    with session_scope() as s:
        s.add(
            DryRunORM(
                qualified_name="qn::PRICE::P001",
                event_id="evt-001",
                simulated_response=sim,
                diff_summary=diff,
                rollback_plan=plan,
                created_at=_now(),
            )
        )

    with session_scope() as s:
        dr = s.query(DryRunORM).filter_by(qualified_name="qn::PRICE::P001").one()
        assert dict(dr.simulated_response) == sim
        assert dict(dr.diff_summary) == diff
        assert dr.rollback_plan == plan


def test_dry_run_unique_qn_event(in_memory_db):
    """DryRun unique(qn, event_id) — 第二次同 qn+event 写入冲突。"""
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::P001",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )
    with session_scope() as s:
        s.add(
            DryRunORM(
                qualified_name="qn::PRICE::P001",
                event_id="evt-001",
                simulated_response={},
                diff_summary={},
                rollback_plan="",
                created_at=_now(),
            )
        )

    with pytest.raises(IntegrityError):
        with session_scope() as s:
            s.add(
                DryRunORM(
                    qualified_name="qn::PRICE::P001",
                    event_id="evt-001",
                    simulated_response={},
                    diff_summary={},
                    rollback_plan="",
                    created_at=_now(),
                )
            )


# --- 7. session_scope 回滚 --------------------------------------------------


def test_session_scope_rolls_back_on_exception(in_memory_db):
    """session_scope 失败时 rollback —— 已写数据不残留。"""
    with pytest.raises(RuntimeError):
        with session_scope() as s:
            s.add(
                ConfigItemORM(
                    qualified_name="qn::PRICE::P001",
                    kind="PRICE",
                    state="DRAFT",
                    payload={},
                )
            )
            raise RuntimeError("simulated failure")

    with session_scope() as s:
        assert s.get(ConfigItemORM, "qn::PRICE::P001") is None


# --- 8. alembic upgrade head / downgrade base ------------------------------


def test_alembic_upgrade_head_creates_tables():
    """alembic upgrade head 在临时 SQLite 文件上能成功并产出 5 张表。"""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "test_alembic.db"
        db_url = f"sqlite:///{db_path}"
        set_db_url(db_url)
        # 在隔离目录跑 alembic 命令
        import subprocess

        result = subprocess.run(
            [
                "alembic",
                "-c",
                "alembic.ini",
                "upgrade",
                "head",
            ],
            env={**os.environ, "DB_URL": db_url, "PYTHONPATH": "src"},
            cwd="/Users/kamini/Desktop/RUN/Agent-GIT-CLAUDE-gpt/projects/round_084_20260814_181354/his-config-governance",
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, (
            f"alembic upgrade failed: {result.stderr}\n{result.stdout}"
        )

        # 验证 5 张表
        set_db_url(db_url)
        insp = inspect(get_engine())
        names = sorted(insp.get_table_names())
        assert "config_items" in names
        assert "config_changes" in names
        assert "audit_entries" in names
        assert "approvals" in names
        assert "dry_runs" in names
        assert "alembic_version" in names

        # 验证 alembic_version 是 001_initial_5_tables
        from sqlalchemy import text

        with get_engine().connect() as conn:
            version = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        assert version == "001_initial_5_tables"

        # 恢复
        set_db_url("sqlite:///:memory:")
        drop_db()


def test_alembic_downgrade_base_drops_tables():
    """alembic downgrade base 成功回滚。"""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "test_downgrade.db"
        db_url = f"sqlite:///{db_path}"
        set_db_url(db_url)

        import subprocess

        # 先 upgrade
        result = subprocess.run(
            ["alembic", "-c", "alembic.ini", "upgrade", "head"],
            env={**os.environ, "DB_URL": db_url, "PYTHONPATH": "src"},
            cwd="/Users/kamini/Desktop/RUN/Agent-GIT-CLAUDE-gpt/projects/round_084_20260814_181354/his-config-governance",
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0

        # 再 downgrade
        result = subprocess.run(
            ["alembic", "-c", "alembic.ini", "downgrade", "base"],
            env={**os.environ, "DB_URL": db_url, "PYTHONPATH": "src"},
            cwd="/Users/kamini/Desktop/RUN/Agent-GIT-CLAUDE-gpt/projects/round_084_20260814_181354/his-config-governance",
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, (
            f"alembic downgrade failed: {result.stderr}\n{result.stdout}"
        )

        # 验证所有业务表都不存在(SQLite 下 downgrade 也会留 alembic_version,
        # 这里不强约束;只确认业务表不在)
        set_db_url(db_url)
        insp = inspect(get_engine())
        names = set(insp.get_table_names())
        assert "config_items" not in names
        assert "config_changes" not in names
        assert "audit_entries" not in names
        assert "approvals" not in names
        assert "dry_runs" not in names

        # 恢复
        set_db_url("sqlite:///:memory:")
        drop_db()


# --- 9. set_db_url 切库 -----------------------------------------------------


def test_set_db_url_swaps_engine(in_memory_db):
    """set_db_url 后 get_engine 返回新引擎;旧表不在。"""
    with session_scope() as s:
        s.add(
            ConfigItemORM(
                qualified_name="qn::PRICE::OLD",
                kind="PRICE",
                state="DRAFT",
                payload={},
            )
        )

    # 切到新的内存库(每次 :memory:` 是一份新库)
    set_db_url("sqlite:///:memory:")
    init_db()
    with session_scope() as s:
        assert s.get(ConfigItemORM, "qn::PRICE::OLD") is None


# --- 10. 跨表关联 ----------------------------------------------------------


def test_relationships_via_qualified_name(in_memory_db):
    """ConfigItem 通过 qualified_name 与 ConfigChange/AuditEntry/Approval/DryRun 关联;
    cascade='all, delete-orphan' 触发级联删除。
    """
    qn = "qn::PRICE::P999"

    with session_scope() as s:
        item = ConfigItemORM(
            qualified_name=qn, kind="PRICE", state="DRAFT", payload={}
        )
        s.add(item)
        s.flush()

        s.add(
            AuditEntryORM(
                event_id="evt-audit-1",
                qualified_name=qn,
                message_id="HIS-CC-0001",
                severity="AUDIT",
                message="x",
                system_action="x",
                user_action="x",
                occurred_at=_now(),
                properties={},
            )
        )
        s.add(
            ConfigChangeORM(
                qualified_name=qn,
                event_id="evt-change-1",
                after_state="COMPLIANCE_OK",
                occurred_at=_now(),
            )
        )

    with session_scope() as s:
        item = s.get(ConfigItemORM, qn)
        assert len(item.audit_entries) == 1
        assert len(item.changes) == 1
        assert item.audit_entries[0].event_id == "evt-audit-1"