import enum
import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import JSON, BigInteger, DateTime, Enum, ForeignKey, String, Text, Uuid, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

# Plain JSON everywhere except Postgres, where it's stored as JSONB (indexable,
# more efficient). Lets tests run against SQLite without a separate schema.
_JSONVariant = JSON().with_variant(JSONB(), "postgresql")

from app.db import Base

if TYPE_CHECKING:
    from app.models.user import User


class JobVersion(str, enum.Enum):
    AF2 = "af2"
    AF3 = "af3"


class JobStatus(str, enum.Enum):
    # Waiting for the dispatcher (app.dispatcher) to send it to the HPC.
    QUEUED = "queued"
    # The dispatcher has picked it up and is running the HPC-side script.
    DISPATCHING = "dispatching"
    # The dispatch script succeeded, but the HPC hasn't reported a SLURM state
    # for the job yet.
    SUBMITTED = "submitted"
    # The statuses below come from the HPC's get_status script, read
    # periodically by the dispatcher (app.dispatcher.refresh_statuses).
    # Waiting in the SLURM queue.
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    # Either the dispatch failed, or the job failed or was cancelled on the HPC.
    FAILED = "failed"


class ResultsStatus(str, enum.Enum):
    """Where a completed job's results archive is (see app.results). The job
    itself stays `completed` throughout.
    """

    # Not staged: never asked for, or the staged copy expired and was deleted.
    NONE = "none"
    # The user asked for it; waiting for the dispatcher to run the HPC-side
    # export script.
    REQUESTED = "requested"
    # The export script handed the upload to the HPC; waiting for its callback.
    EXPORTING = "exporting"
    # In the bucket and downloadable until `results_expires_at`.
    READY = "ready"
    # The export failed or timed out; the user can ask again.
    FAILED = "failed"


# Results states that take up one of the user's staging slots.
RESULTS_ACTIVE_STATUSES = (ResultsStatus.REQUESTED, ResultsStatus.EXPORTING, ResultsStatus.READY)


# Statuses of jobs still waiting for their dispatch call.
PENDING_DISPATCH_STATUSES = (JobStatus.QUEUED, JobStatus.DISPATCHING)

# Statuses of jobs on the HPC that haven't finished yet: the ones whose status
# the dispatcher keeps asking the HPC for.
HPC_ACTIVE_STATUSES = (JobStatus.SUBMITTED, JobStatus.PENDING, JobStatus.RUNNING)


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )

    version: Mapped[JobVersion] = mapped_column(
        Enum(
            JobVersion,
            name="job_version",
            native_enum=False,
            length=8,
            values_callable=lambda enum_cls: [e.value for e in enum_cls],
        ),
        nullable=False,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    # Denormalized from validated_input.general.sample_id (see app.api.jobs.create_job),
    # same as `name` above, so the submissions list can show/sort/filter on it without
    # unpacking input_payload per row. Nullable: af3 inputs don't have a `general` block
    # yet (see app.schemas.af3's TODO), so it's None there for now.
    sample_id: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    status: Mapped[JobStatus] = mapped_column(
        Enum(
            JobStatus,
            name="job_status",
            native_enum=False,
            length=16,
            values_callable=lambda enum_cls: [e.value for e in enum_cls],
        ),
        nullable=False,
        default=JobStatus.QUEUED,
        index=True,
    )
    # When the dispatcher last picked this job up. Per user, the latest value
    # drives fair ordering between users (see app.dispatch_queue). Reset to
    # NULL if the HPC turned out to be unreachable, since nothing was sent.
    dispatch_started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    input_payload: Mapped[dict[str, Any]] = mapped_column(_JSONVariant, nullable=False)

    # Stdout of the HPC-side dispatch script (see app.hpc.HPCConnection.dispatch), not a
    # SLURM job id - we have no synchronous visibility into the eventual
    # `sbatch` submission, which happens entirely on the HPC side. Text, not a
    # short String, since script stdout isn't bounded the way a job id was.
    hpc_job_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Results staging (app.results). Only meaningful once the job is completed.
    results_status: Mapped[ResultsStatus] = mapped_column(
        Enum(
            ResultsStatus,
            name="results_status",
            native_enum=False,
            length=16,
            values_callable=lambda enum_cls: [e.value for e in enum_cls],
        ),
        nullable=False,
        default=ResultsStatus.NONE,
        server_default=ResultsStatus.NONE.value,
        index=True,
    )
    results_requested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # When the dispatcher last ran the export script for this request.
    results_export_started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    results_ready_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    results_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Key in S3_RESULTS_BUCKET, `<version>/<job_id><ext>` (version: af2, af3; ext: .tar.gz, ...).
    results_object_key: Mapped[str | None] = mapped_column(String(512), nullable=True)
    # Read from S3 (HEAD), not taken from the HPC's word.
    results_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    results_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    # The S3 multipart upload the HPC is sending parts to through
    # /api/hpc/jobs/{id}/results/uploads/..., and the key it will complete as.
    # At most one per job: starting a new one aborts the old one.
    results_upload_id: Mapped[str | None] = mapped_column(String(512), nullable=True)
    results_upload_key: Mapped[str | None] = mapped_column(String(512), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )

    user: Mapped["User"] = relationship(back_populates="jobs")

    @property
    def results(self) -> dict[str, Any]:
        """The results_* columns, shaped for app.schemas.job.JobResults."""
        return {
            "status": self.results_status or ResultsStatus.NONE,
            "requested_at": self.results_requested_at,
            "ready_at": self.results_ready_at,
            "expires_at": self.results_expires_at,
            "size_bytes": self.results_size_bytes,
            "error": self.results_error,
        }
