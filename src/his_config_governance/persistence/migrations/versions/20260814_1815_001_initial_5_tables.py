"""initial 5 tables

Revision ID: 001_initial_5_tables
Revises:
Create Date: 2026-08-14 18:17:00

首次迁移 —— 创建五张表:

- config_items     —— `ConfigItemORM`,qualified_name PK
- config_changes   —— `ConfigChangeORM`,autoincrement id + event_id unique
- audit_entries    —— `AuditEntryORM`,event_id PK(uuid4)
- approvals        —— `ApprovalORM`,unique(qn, event_id)
- dry_runs         —— `DryRunORM`,unique(qn, event_id)
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "001_initial_5_tables"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # --- config_items ---
    op.create_table(
        "config_items",
        sa.Column("qualified_name", sa.String(length=255), nullable=False),
        sa.Column("kind", sa.String(length=32), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("qualified_name"),
    )
    op.create_index("ix_config_items_state", "config_items", ["state"])

    # --- config_changes ---
    op.create_table(
        "config_changes",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column(
            "qualified_name",
            sa.String(length=255),
            nullable=False,
        ),
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("before_state", sa.String(length=32), nullable=True),
        sa.Column("after_state", sa.String(length=32), nullable=False),
        sa.Column("payload_before", sa.JSON(), nullable=True),
        sa.Column("payload_after", sa.JSON(), nullable=True),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["qualified_name"],
            ["config_items.qualified_name"],
            ondelete="CASCADE",
            name="fk_config_changes_qn",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("event_id", name="uq_config_changes_event_id"),
    )
    op.create_index(
        "ix_config_changes_qualified_name", "config_changes", ["qualified_name"]
    )
    op.create_index(
        "ix_config_changes_occurred_at", "config_changes", ["occurred_at"]
    )
    op.create_index(
        "ix_config_changes_qn_occurred",
        "config_changes",
        ["qualified_name", "occurred_at"],
    )

    # --- audit_entries ---
    op.create_table(
        "audit_entries",
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("parent_event_id", sa.String(length=64), nullable=True),
        sa.Column(
            "qualified_name",
            sa.String(length=255),
            nullable=False,
        ),
        sa.Column("message_id", sa.String(length=32), nullable=False),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column("system_action", sa.Text(), nullable=False),
        sa.Column("user_action", sa.Text(), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("properties", sa.JSON(), nullable=False),
        sa.ForeignKeyConstraint(
            ["qualified_name"],
            ["config_items.qualified_name"],
            ondelete="CASCADE",
            name="fk_audit_entries_qn",
        ),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index(
        "ix_audit_entries_parent_event_id",
        "audit_entries",
        ["parent_event_id"],
    )
    op.create_index(
        "ix_audit_entries_qualified_name", "audit_entries", ["qualified_name"]
    )
    op.create_index("ix_audit_entries_message_id", "audit_entries", ["message_id"])
    op.create_index(
        "ix_audit_entries_occurred_at", "audit_entries", ["occurred_at"]
    )
    op.create_index(
        "ix_audit_entries_qn_occurred",
        "audit_entries",
        ["qualified_name", "occurred_at"],
    )

    # --- approvals ---
    op.create_table(
        "approvals",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column(
            "qualified_name",
            sa.String(length=255),
            nullable=False,
        ),
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("confirmed_by", sa.String(length=64), nullable=True),
        sa.Column("confirmed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("issued_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["qualified_name"],
            ["config_items.qualified_name"],
            ondelete="CASCADE",
            name="fk_approvals_qn",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "qualified_name", "event_id", name="uq_approvals_qn_event"
        ),
    )
    op.create_index(
        "ix_approvals_qualified_name", "approvals", ["qualified_name"]
    )

    # --- dry_runs ---
    op.create_table(
        "dry_runs",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column(
            "qualified_name",
            sa.String(length=255),
            nullable=False,
        ),
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("simulated_response", sa.JSON(), nullable=False),
        sa.Column("diff_summary", sa.JSON(), nullable=False),
        sa.Column("rollback_plan", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["qualified_name"],
            ["config_items.qualified_name"],
            ondelete="CASCADE",
            name="fk_dry_runs_qn",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "qualified_name", "event_id", name="uq_dry_runs_qn_event"
        ),
    )
    op.create_index("ix_dry_runs_qualified_name", "dry_runs", ["qualified_name"])
    op.create_index("ix_dry_runs_created_at", "dry_runs", ["created_at"])


def downgrade() -> None:
    op.drop_index("ix_dry_runs_created_at", table_name="dry_runs")
    op.drop_index("ix_dry_runs_qualified_name", table_name="dry_runs")
    op.drop_table("dry_runs")

    op.drop_index("ix_approvals_qualified_name", table_name="approvals")
    op.drop_table("approvals")

    op.drop_index("ix_audit_entries_qn_occurred", table_name="audit_entries")
    op.drop_index("ix_audit_entries_occurred_at", table_name="audit_entries")
    op.drop_index("ix_audit_entries_message_id", table_name="audit_entries")
    op.drop_index("ix_audit_entries_qualified_name", table_name="audit_entries")
    op.drop_index("ix_audit_entries_parent_event_id", table_name="audit_entries")
    op.drop_table("audit_entries")

    op.drop_index("ix_config_changes_qn_occurred", table_name="config_changes")
    op.drop_index("ix_config_changes_occurred_at", table_name="config_changes")
    op.drop_index("ix_config_changes_qualified_name", table_name="config_changes")
    op.drop_table("config_changes")

    op.drop_index("ix_config_items_state", table_name="config_items")
    op.drop_table("config_items")