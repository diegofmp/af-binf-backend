import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.job import JobStatus, JobVersion, ResultsStatus
from app.schemas.af2 import AF2Input
from app.schemas.af3 import AF3Input


class JobCreate(BaseModel):
    """Request body for POST /jobs.

    `input` is intentionally typed as a plain dict here: the concrete shape
    depends on `version` (af2 -> AF2Input, af3 -> AF3Input). It is validated
    against the matching schema in the submission endpoint via
    `validated_input()`, before any Job row is created. This keeps the
    discriminated validation explicit and gives us full control over the
    error response shape rather than relying on a pydantic discriminated
    union (which would require inlining both schemas under a shared field).

    The frontend sends `input` as nested tabs (a tab's own fields and its
    nested sub-tabs sit as siblings on the same object), e.g. for af2:
    { "general": {...}, "sample": { "database": {...}, "model": {...},
    "sequence": {...} } }. See app/schemas/af2.py and app/schemas/common.py.
    """

    version: JobVersion
    name: str = Field(..., min_length=1, max_length=255)
    input: dict[str, Any]

    def validated_input(self) -> AF2Input | AF3Input:
        if self.version == JobVersion.AF2:
            return AF2Input.model_validate(self.input)
        return AF3Input.model_validate(self.input)


class JobResults(BaseModel):
    """Where the job's results archive is (see app.results). `expires_at` and
    `size_bytes` are set while `ready`; `error` while `failed`.
    """

    status: ResultsStatus
    requested_at: datetime | None
    ready_at: datetime | None
    expires_at: datetime | None
    size_bytes: int | None
    error: str | None


class JobResultsDownload(BaseModel):
    """Response for GET /jobs/{id}/results/download. `url` downloads the
    archive through this API with no other credentials until
    `url_expires_at` (ask again for a fresh one after that); a download
    that has started isn't cut off when it expires.
    """

    url: str
    url_expires_at: datetime
    filename: str
    size_bytes: int | None


# S3 multipart limits: at most 10,000 parts per upload.
MAX_UPLOAD_PARTS = 10_000


class ResultsUploadStart(BaseModel):
    """Body of POST /hpc/jobs/{id}/results/uploads: the HPC starts sending
    the job's results archive. It will be stored as `<version>/<job_id><ext>`
    (version: af2, af3), with the extension of `filename`.
    """

    # A bare file name (no path). Only its extension is used: in the bucket key
    # and in the download name.
    filename: str = Field(..., pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$")


class ResultsUploadStarted(BaseModel):
    """Every part but the last must be between 5 MiB (an S3 rule) and
    `max_part_bytes`; at most `max_parts` parts.
    """

    upload_id: str
    max_part_bytes: int
    max_parts: int = MAX_UPLOAD_PARTS


class ResultsUploadPartStored(BaseModel):
    part_number: int
    size_bytes: int


class ResultsUploadComplete(BaseModel):
    """Body of POST /hpc/jobs/{id}/results/uploads/{upload_id}/complete:
    how many parts were sent (numbered 1..part_count). Checked against what
    actually arrived, so a lost part can't go unnoticed.
    """

    part_count: int = Field(..., ge=1, le=MAX_UPLOAD_PARTS)


class ResultsFailedCallback(BaseModel):
    """Body of POST /hpc/jobs/{id}/results/failed. `error` is shown to the
    user. Aborts the upload in progress, if any. A transfer that has started
    an upload sends its `upload_id`, so it can't fail a newer export that
    replaced it (409 instead).
    """

    error: str = Field(..., min_length=1, max_length=4000)
    upload_id: str | None = Field(default=None, min_length=1, max_length=1024)


class JobRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    version: JobVersion
    name: str
    sample_id: str | None
    status: JobStatus
    input_payload: dict[str, Any]
    # Stdout of the HPC-side dispatch script, not a SLURM job id - the eventual
    # `sbatch` submission happens on the HPC side, out of our view. See
    # app.hpc.HPCConnection.dispatch.
    hpc_job_id: str | None
    error_message: str | None
    created_at: datetime
    updated_at: datetime
    # While `queued`: 1-based place in the dispatch queue across all users
    # (1 = next). An estimate, see app.dispatch_queue.queue_position. Null in
    # any other status.
    queue_position: int | None = None
    # Results staging; only ever leaves `none` once the job is completed.
    results: JobResults


class JobCreateResponse(JobRead):
    """Response for POST /jobs - adds the URL for pulling `input_payload` back as
    a JSON file from the HPC side (see GET /jobs/{id}/input.json, authenticated
    with the shared HPC_PULL_API_KEY rather than anything returned here).
    """

    input_pull_url: str


class JobValidateResponse(BaseModel):
    """Response for POST /jobs/validate - no job is created, so there's no id/status
    to return. `normalized_input` is the input as `JobCreate.validated_input()`
    produced it (defaults filled in, values coerced), for the frontend to compare
    against what it sent if useful.
    """

    valid: bool = True
    normalized_input: dict[str, Any]


class JobListItem(BaseModel):
    """One row of GET /jobs - just enough for a submissions list, not the full
    (and much heavier) input_payload that JobRead carries.
    """

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    sample_id: str | None
    status: JobStatus
    # Where the job's results archive is (see JobResults.status), e.g. to
    # show a "ready to download" badge. Details are on GET /jobs/{id}.
    results_status: ResultsStatus
    created_at: datetime
    updated_at: datetime


class JobListResponse(BaseModel):
    items: list[JobListItem]
    total: int
    page: int
    page_size: int


class JobQuotaResponse(BaseModel):
    """Response for GET /jobs/quota - the current user's rolling submission quota.

    `limit`, `remaining` and `next_slot_at` are null when the quota is disabled
    (JOB_QUOTA_MAX_SUBMISSIONS=0). `next_slot_at` is when the oldest job still
    counted leaves the window and frees a slot (null if nothing is counted);
    when `remaining` is 0, it's the earliest time the user can submit again.
    """

    limit: int | None
    window_hours: int
    used: int
    remaining: int | None
    next_slot_at: datetime | None
