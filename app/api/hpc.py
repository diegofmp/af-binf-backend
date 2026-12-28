"""Endpoints the HPC side calls, authenticated with the shared
HPC_PULL_API_KEY (Authorization: Bearer), not the SSO session.

They live under /api/hpc/ so the CSRF middleware can exempt them as a group:
CSRF protects cookie-authenticated requests, and these carry no cookie.

The results upload is an S3 multipart upload proxied through here, since the
HPC can't reach the bucket itself:

    POST /hpc/jobs/{id}/results/uploads                       {"filename": ...}
    PUT  /hpc/jobs/{id}/results/uploads/{upload_id}/parts/{n}  raw bytes, n = 1, 2, ...
    POST /hpc/jobs/{id}/results/uploads/{upload_id}/complete  {"part_count": N}

or, if anything goes wrong, POST /hpc/jobs/{id}/results/failed. Each part is
streamed straight into S3, so the API holds at most a small buffer of it.
"""

from fastapi import APIRouter, Depends, HTTPException, Path, Request, status
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import ClientDisconnect

from app import results, storage
from app.auth.pull_token import get_job_by_pull_api_key
from app.config import get_settings
from app.db import get_db
from app.logging import get_logger
from app.models.job import Job
from app.schemas.job import (
    MAX_UPLOAD_PARTS,
    JobResults,
    ResultsFailedCallback,
    ResultsUploadComplete,
    ResultsUploadPartStored,
    ResultsUploadStart,
    ResultsUploadStarted,
)

router = APIRouter(prefix="/hpc", tags=["hpc"])
logger = get_logger(__name__)


def _require_results_enabled() -> None:
    if not get_settings().results_enabled:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="results staging is not configured on this server",
        )


def _conflict(exc: Exception) -> HTTPException:
    return HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))


@router.post(
    "/jobs/{job_id}/results/uploads",
    response_model=ResultsUploadStarted,
    status_code=status.HTTP_201_CREATED,
)
async def start_results_upload(
    payload: ResultsUploadStart,
    job: Job = Depends(get_job_by_pull_api_key),
    db: AsyncSession = Depends(get_db),
) -> ResultsUploadStarted:
    """Start uploading the job's results archive. Aborts any upload already
    in progress for the job (e.g. from a restarted transfer), so only the
    newest one can complete. 409 if no export is pending for the job.
    """
    _require_results_enabled()
    try:
        upload_id = await results.start_upload(job, payload.filename)
    except results.ResultsStateError as exc:
        raise _conflict(exc) from exc
    await db.commit()
    return ResultsUploadStarted(
        upload_id=upload_id, max_part_bytes=get_settings().results_upload_max_part_bytes
    )


@router.put(
    "/jobs/{job_id}/results/uploads/{upload_id}/parts/{part_number}",
    response_model=ResultsUploadPartStored,
)
async def upload_results_part(
    request: Request,
    upload_id: str,
    part_number: int = Path(..., ge=1, le=MAX_UPLOAD_PARTS),
    job: Job = Depends(get_job_by_pull_api_key),
    db: AsyncSession = Depends(get_db),
) -> ResultsUploadPartStored:
    """Store one part: the raw request body (application/octet-stream), with
    a Content-Length. Sending a part number again replaces it, so a failed
    part can simply be retried.

    411 without a Content-Length, 413 above `max_part_bytes`, 409 if the
    upload isn't (any more) in progress, 502 if S3 refused the part.
    """
    _require_results_enabled()
    try:
        key = results.check_upload(job, upload_id)
    except results.ResultsStateError as exc:
        raise _conflict(exc) from exc
    # Don't hold a database connection while the part streams in. The
    # rollback expires `job`, so don't touch it after this.
    job_id = str(job.id)
    await db.rollback()

    try:
        length = int(request.headers["content-length"])
    except (KeyError, ValueError):
        raise HTTPException(
            status_code=status.HTTP_411_LENGTH_REQUIRED, detail="Content-Length is required"
        ) from None
    if length <= 0:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="empty part")
    max_bytes = get_settings().results_upload_max_part_bytes
    if length > max_bytes:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail=f"a part can be at most {max_bytes} bytes",
        )

    try:
        await storage.get_storage().upload_part(
            key, upload_id, part_number, request.stream(), length
        )
    except storage.UploadNotFound as exc:
        raise _conflict(results.ResultsStateError("no such upload in progress")) from exc
    except ClientDisconnect:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail="the part was cut off"
        ) from None
    except storage.StorageError as exc:
        logger.error(
            "hpc.results.part_failed", job_id=job_id, part=part_number, error=str(exc)
        )
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc)) from exc
    return ResultsUploadPartStored(part_number=part_number, size_bytes=length)


@router.post(
    "/jobs/{job_id}/results/uploads/{upload_id}/complete", response_model=JobResults
)
async def complete_results_upload(
    payload: ResultsUploadComplete,
    upload_id: str,
    job: Job = Depends(get_job_by_pull_api_key),
    db: AsyncSession = Depends(get_db),
) -> JobResults:
    """All parts are sent: assemble them and make the archive downloadable.
    409 if the part count doesn't match what arrived (send the missing
    parts and complete again) or the upload isn't in progress. Calling it
    again once the results are ready is fine.
    """
    _require_results_enabled()
    try:
        await results.complete_upload(job, upload_id, payload.part_count)
    except (results.ResultsStateError, results.ResultsObjectMissing, storage.StorageError) as exc:
        raise _conflict(exc) from exc
    await db.commit()
    await db.refresh(job)
    return JobResults.model_validate(job.results)


@router.post("/jobs/{job_id}/results/failed", response_model=JobResults)
async def results_failed(
    payload: ResultsFailedCallback,
    job: Job = Depends(get_job_by_pull_api_key),
    db: AsyncSession = Depends(get_db),
) -> JobResults:
    """The export failed; `error` is shown to the user, who can try again.
    Aborts the upload in progress, if any. 409 if no export is pending, or
    if `upload_id` is given and isn't the upload in progress (the transfer
    was superseded by a newer request, which carries on).
    """
    _require_results_enabled()
    try:
        await results.mark_failed(job, payload.error, payload.upload_id)
    except results.ResultsStateError as exc:
        raise _conflict(exc) from exc
    await db.commit()
    await db.refresh(job)
    return JobResults.model_validate(job.results)
