"""payments core

Revision ID: 002
Revises: 001
Create Date: 2026-12-08

"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "002"
down_revision: str | None = "001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "ledger_entries",
        sa.Column("refund_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.drop_constraint("uq_ledger_tx_kind", "ledger_entries", type_="unique")
    op.create_index("ix_ledger_tx", "ledger_entries", ["transaction_id"])
    op.create_index(
        "uq_ledger_tx_kind",
        "ledger_entries",
        ["transaction_id", "kind"],
        unique=True,
        postgresql_where=sa.text("refund_id IS NULL"),
    )
    op.create_index(
        "uq_ledger_refund_id",
        "ledger_entries",
        ["refund_id"],
        unique=True,
        postgresql_where=sa.text("kind = 'refund'"),
    )

    op.create_index(
        "ix_ledger_holds_account_day",
        "ledger_entries",
        ["account_id", "created_at"],
        postgresql_where=sa.text("kind = 'hold'"),
    )
    op.create_table(
        "payments",
        sa.Column("transaction_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("account_id", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("amount", sa.Numeric(18, 4), nullable=False),
        sa.Column("captured", sa.Numeric(18, 4), nullable=False),
        sa.Column("refunded", sa.Numeric(18, 4), nullable=False),
        sa.Column("reserved", sa.Numeric(18, 4), server_default="0", nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("transaction_id"),
    )
    op.create_table(
        "refunds",
        sa.Column("refund_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("transaction_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("amount", sa.Numeric(18, 4), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("refund_id"),
        sa.UniqueConstraint("idempotency_key", name="uq_refunds_idempotency_key"),
    )
    op.create_table(
        "psp_events",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("provider_event_id", sa.String(length=128), nullable=False),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("provider_event_id", name="uq_psp_events_provider_event_id"),
    )
    op.create_table(
        "account_limits",
        sa.Column("account_id", sa.String(length=128), nullable=False),
        sa.Column("per_tx", sa.Numeric(18, 4), nullable=False),
        sa.Column("daily", sa.Numeric(18, 4), nullable=False),
        sa.PrimaryKeyConstraint("account_id"),
    )
    op.create_table(
        "reconciliation_issues",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("kind", sa.String(length=64), nullable=False),
        sa.Column("transaction_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("detail", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )


def downgrade() -> None:
    op.drop_table("reconciliation_issues")
    op.drop_table("account_limits")
    op.drop_table("psp_events")
    op.drop_table("refunds")
    op.drop_table("payments")
    op.drop_index("ix_ledger_holds_account_day", table_name="ledger_entries")
    op.drop_index("ix_ledger_tx", table_name="ledger_entries")
    op.drop_index("uq_ledger_refund_id", table_name="ledger_entries")
    op.drop_index("uq_ledger_tx_kind", table_name="ledger_entries")
    op.create_unique_constraint("uq_ledger_tx_kind", "ledger_entries", ["transaction_id", "kind"])
    op.drop_column("ledger_entries", "refund_id")
