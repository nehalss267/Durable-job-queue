"""contract evidence: request hashes, attempt history and operator audit

Revision ID: 0002_contract_evidence
Revises: 0001_initial
Create Date: 2026-11-28

"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0002_contract_evidence"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("request_hash", sa.Text(), nullable=True))
    op.add_column(
        "jobs",
        sa.Column("manual_retries", sa.Integer(), server_default=sa.text("0"), nullable=False),
    )
    op.create_check_constraint(
        "ck_jobs_manual_retries", "jobs", "manual_retries >= 0"
    )

    op.create_table(
        "job_attempts",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.Text(), nullable=False),
        sa.Column("lease_token_hash", sa.Text(), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "outcome", sa.Text(), server_default=sa.text("'running'"), nullable=False
        ),
        sa.Column("error_code", sa.Text(), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("result_summary", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.CheckConstraint(
            "outcome IN ('running', 'succeeded', 'retryable_failure', "
            "'permanent_failure', 'lease_expired')",
            name="ck_job_attempts_outcome",
        ),
        sa.ForeignKeyConstraint(
            ["job_id"], ["jobs.id"], name="fk_job_attempts_job_id", ondelete="CASCADE"
        ),
        sa.UniqueConstraint("job_id", "attempt_number", name="uq_job_attempts_job_attempt"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_job_attempts_job", "job_attempts", ["job_id", "attempt_number"])

    op.create_table(
        "operator_actions",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("action", sa.Text(), nullable=False),
        sa.Column("reason", sa.Text(), nullable=True),
        sa.Column("operator", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("action IN ('manual_retry')", name="ck_operator_actions_action"),
        sa.ForeignKeyConstraint(
            ["job_id"], ["jobs.id"], name="fk_operator_actions_job_id", ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_operator_actions_job", "operator_actions", ["job_id", "created_at"])

    op.add_column(
        "partner_calls",
        sa.Column("attempts", sa.Integer(), server_default=sa.text("1"), nullable=False),
    )
    op.create_unique_constraint(
        "uq_partner_calls_idempotency_key", "partner_calls", ["idempotency_key"]
    )


def downgrade() -> None:
    op.drop_constraint("uq_partner_calls_idempotency_key", "partner_calls", type_="unique")
    op.drop_column("partner_calls", "attempts")
    op.drop_index("ix_operator_actions_job", table_name="operator_actions")
    op.drop_table("operator_actions")
    op.drop_index("ix_job_attempts_job", table_name="job_attempts")
    op.drop_table("job_attempts")
    op.drop_constraint("ck_jobs_manual_retries", "jobs", type_="check")
    op.drop_column("jobs", "manual_retries")
    op.drop_column("jobs", "request_hash")
