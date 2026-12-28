"""results staging: jobs.results_* columns

A completed job's results can be staged on S3 on request for a limited time
(see app.results).

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-28

"""
from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "jobs",
        sa.Column("results_status", sa.String(16), nullable=False, server_default="none"),
    )
    op.create_check_constraint(
        "ck_jobs_results_status",
        "jobs",
        "results_status IN ('none', 'requested', 'exporting', 'ready', 'failed')",
    )
    op.create_index("ix_jobs_results_status", "jobs", ["results_status"])
    for name in (
        "results_requested_at",
        "results_export_started_at",
        "results_ready_at",
        "results_expires_at",
    ):
        op.add_column("jobs", sa.Column(name, sa.DateTime(timezone=True), nullable=True))
    op.add_column("jobs", sa.Column("results_object_key", sa.String(512), nullable=True))
    op.add_column("jobs", sa.Column("results_size_bytes", sa.BigInteger(), nullable=True))
    op.add_column("jobs", sa.Column("results_error", sa.Text(), nullable=True))
    op.add_column("jobs", sa.Column("results_upload_id", sa.String(512), nullable=True))
    op.add_column("jobs", sa.Column("results_upload_key", sa.String(512), nullable=True))


def downgrade() -> None:
    # Staged archives and unfinished uploads are left in the bucket.
    for name in (
        "results_upload_key",
        "results_upload_id",
        "results_error",
        "results_size_bytes",
        "results_object_key",
        "results_expires_at",
        "results_ready_at",
        "results_export_started_at",
        "results_requested_at",
    ):
        op.drop_column("jobs", name)
    op.drop_index("ix_jobs_results_status", table_name="jobs")
    op.drop_constraint("ck_jobs_results_status", "jobs", type_="check")
    op.drop_column("jobs", "results_status")
