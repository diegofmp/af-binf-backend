"""Downloading a staged results archive: GET /api/results/{token}/{filename}.

The bucket isn't reachable from outside, so the archive is streamed from S3
through here. The link itself is the credential (a signed token, see
app.results.download_url), handed out by GET /jobs/{id}/results/download
to the job's owner. So a plain browser navigation works, and so does `wget`
on a workstation.

Range requests are passed through to S3, so interrupted downloads resume.
"""

import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.background import BackgroundTask

from app import results, storage
from app.config import get_settings
from app.db import get_db
from app.logging import get_logger
from app.models.job import Job, ResultsStatus

router = APIRouter(prefix="/results", tags=["results"])
logger = get_logger(__name__)

# Downloads this process is streaming right now (one event loop, so a plain
# counter is enough). See RESULTS_MAX_CONCURRENT_DOWNLOADS.
_active_downloads = 0
_BUSY_RETRY_AFTER_SECONDS = 30


async def _staged_job(db: AsyncSession, job_id: uuid.UUID, key: str) -> Job:
    """The job the link is for, if it still has that archive staged."""
    job = await db.get(Job, job_id)
    expires_at = results.aware(job.results_expires_at) if job else None
    if (
        job is None
        or job.results_status != ResultsStatus.READY
        or job.results_object_key != key
        or expires_at is None
        or expires_at <= datetime.now(UTC)
    ):
        raise HTTPException(
            status_code=status.HTTP_410_GONE,
            detail="these results are no longer available; request them again",
        )
    return job


@router.api_route("/{token}/{filename}", methods=["GET", "HEAD"])
async def download_results_file(
    token: str,
    filename: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> Response:
    """Stream the archive the link was made for. `filename` is cosmetic
    (the saved name comes from Content-Disposition); only the token counts.

    403 if the link is invalid or expired (get a new one), 410 if the
    archive is gone, 503 if this process is at RESULTS_MAX_CONCURRENT_DOWNLOADS.
    """
    global _active_downloads
    settings = get_settings()
    if not settings.results_enabled:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="not found")
    try:
        job_id, key = results.read_download_token(token)
    except results.InvalidDownloadToken as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc

    job = await _staged_job(db, job_id, key)
    download_name = results.download_filename(job)
    # The download can run for hours: don't hold a database connection.
    await db.rollback()

    limit = settings.results_max_concurrent_downloads
    if limit and _active_downloads >= limit:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="too many downloads in progress, please try again shortly",
            headers={"Retry-After": str(_BUSY_RETRY_AFTER_SECONDS)},
        )

    head = request.method == "HEAD"
    try:
        stream = await storage.get_storage().open_stream(
            key,
            head=head,
            range_header=request.headers.get("range"),
            if_range=request.headers.get("if-range"),
        )
    except storage.StorageError as exc:
        logger.error("results.download.storage_error", job_id=str(job_id), error=str(exc))
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY, detail="the file store is unavailable"
        ) from exc
    if stream is None:
        raise HTTPException(
            status_code=status.HTTP_410_GONE,
            detail="these results are no longer available; request them again",
        )

    headers = {
        **stream.headers,
        "Content-Disposition": f'attachment; filename="{download_name}"',
        "Cache-Control": "private, no-store",
    }
    if head:
        await stream.aclose()
        return Response(
            status_code=stream.status_code, headers=headers, media_type="application/octet-stream"
        )

    _active_downloads += 1
    released = False

    async def release() -> None:
        # Runs when the body is done and again after the response (also on a
        # client disconnect); only the first call counts.
        global _active_downloads
        nonlocal released
        if not released:
            released = True
            _active_downloads -= 1
            await stream.aclose()

    async def body():
        try:
            async for chunk in stream.body:
                yield chunk
        finally:
            await release()

    logger.info(
        "results.download.start",
        job_id=str(job_id),
        status=stream.status_code,
        range=request.headers.get("range"),
    )
    return StreamingResponse(
        body(),
        status_code=stream.status_code,
        headers=headers,
        media_type="application/octet-stream",
        background=BackgroundTask(release),
    )
