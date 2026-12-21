"""HPC job statuses: pending, running, completed

The dispatcher now asks the HPC for the SLURM state of submitted jobs (see
app.dispatcher.refresh_statuses), so a job can move on from `submitted`.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-21

"""
from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_constraint("ck_jobs_status", "jobs", type_="check")
    op.create_check_constraint(
        "ck_jobs_status",
        "jobs",
        "status IN ('queued', 'dispatching', 'submitted', 'pending', 'running', "
        "'completed', 'failed')",
    )


def downgrade() -> None:
    # The old schema only knew that these jobs reached the HPC.
    op.execute(
        "UPDATE jobs SET status = 'submitted' WHERE status IN ('pending', 'running', 'completed')"
    )
    op.drop_constraint("ck_jobs_status", "jobs", type_="check")
    op.create_check_constraint(
        "ck_jobs_status",
        "jobs",
        "status IN ('queued', 'dispatching', 'submitted', 'failed')",
    )
