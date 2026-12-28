"""Results staging: getting a completed job's output to the user.

The HPC keeps every job's output, but users can't reach it there. On request,
the HPC uploads one archive of it, in parts, through this API into an S3
bucket (SeaweedFS) that only the backend can reach. It stays there for
RESULTS_STAGING_TTL_HOURS and the user downloads it through this API, with a
short-lived signed link. S3 is only a temporary drop zone, not a mirror.

    none ──POST /jobs/{id}/results──▶ requested ──dispatcher runs export script──▶ exporting
      ▲                                                                               │
      │                                    HPC: start upload, send parts, complete ◀──┤
      │                                                                               │
      └──────── expired (archive deleted) ◀── ready ◀─────────────────────────────────┤
                                                                                      │
                failed ◀── export script failed / HPC reports failure / timeout ──────┘

The user can ask again from `none` or `failed`. See docs/results-staging.md.
"""

import asyncio
import io
import re
import tarfile
import uuid
from datetime import UTC, datetime, timedelta

from itsdangerous import BadSignature, URLSafeSerializer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app import storage
from app.config import get_settings
from app.logging import get_logger
from app.models.job import Job, ResultsStatus

logger = get_logger(__name__)

# Results states the HPC may start an upload from. `failed` is included
# because an export whose dispatch looked failed (e.g. the connection dropped
# after the command was sent) may still have gone through.
_UPLOAD_FROM = (ResultsStatus.REQUESTED, ResultsStatus.EXPORTING, ResultsStatus.FAILED)
_READY_FROM = (ResultsStatus.REQUESTED, ResultsStatus.EXPORTING)
_FAILED_FROM = (ResultsStatus.REQUESTED, ResultsStatus.EXPORTING)

_DOWNLOAD_TOKEN_SALT = "results-download"

_UNSAFE_FILENAME_CHARS = re.compile(r"[^A-Za-z0-9._-]+")


class ResultsStateError(Exception):
    """The job's results aren't in a state that allows this transition."""


class ResultsObjectMissing(Exception):
    """The archive isn't in the bucket."""


class InvalidDownloadToken(Exception):
    """A download link that was tampered with or has expired."""


def aware(value: datetime | None) -> datetime | None:
    """SQLite (tests) hands back naive datetimes; they're UTC."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def archive_extension(filename: str) -> str:
    """Everything from the first dot: `.tar.gz` for `results.tar.gz`, `.tar`
    for `results.tar`, "" for a name without one.
    """
    return filename[filename.index(".") :] if "." in filename else ""


def object_key(job: Job, filename: str) -> str:
    """Where a job's archive lives in the bucket: `<version>/<job_id><ext>`,
    e.g. `af2/<job_id>.tar.gz` for an upload named `results.tar.gz`. Only the
    extension of the uploader's file name is kept. A folder per pipeline
    version, as the `<env>-af-results` buckets are laid out
    (ansible-rdm-cluster, seaweedfs).
    """
    return f"{job.version.value}/{job.id}{archive_extension(filename)}"


def _download_serializer() -> URLSafeSerializer:
    return URLSafeSerializer(get_settings().app_secret_key, salt=_DOWNLOAD_TOKEN_SALT)


def download_url(job: Job, expires_at: datetime) -> str:
    """A link that downloads the job's staged archive until `expires_at`,
    with no other credentials: GET /api/results/{token}/{filename}. The
    filename at the end is only there so `wget`/`curl -O` save it under the
    right name.

    The caller caps `expires_at` at the archive's own expiry, so a link never
    outlives the staged copy it was made for. The file endpoint checks again
    that the job is still `ready` with that object.
    """
    token = _download_serializer().dumps(
        {"j": str(job.id), "k": job.results_object_key, "e": int(expires_at.timestamp())}
    )
    return f"{get_settings().results_download_base}/api/results/{token}/{download_filename(job)}"


def read_download_token(token: str) -> tuple[uuid.UUID, str]:
    """(job id, object key) from a download link's token. Raises
    InvalidDownloadToken if it was tampered with or has expired.
    """
    try:
        data = _download_serializer().loads(token)
        job_id, key, expires = uuid.UUID(data["j"]), data["k"], data["e"]
    except (BadSignature, KeyError, TypeError, ValueError) as exc:
        raise InvalidDownloadToken("invalid download link") from exc
    if datetime.now(UTC).timestamp() >= expires:
        raise InvalidDownloadToken("this download link has expired")
    return job_id, key


def download_filename(job: Job) -> str:
    """Name the browser saves the archive under: sample id (or job name) plus
    a short job id, keeping the archive's own extension (.tar, .tar.gz, ...).
    """
    # The key's last segment is `<job_id><ext>`; a UUID has no dots.
    extension = archive_extension((job.results_object_key or "").rsplit("/", 1)[-1])
    base = _UNSAFE_FILENAME_CHARS.sub("_", job.sample_id or job.name).strip("._") or "results"
    return f"{base[:100]}_{job.id.hex[:8]}{extension}"


def clear(job: Job, status: ResultsStatus = ResultsStatus.NONE) -> None:
    """Reset every results field, leaving the job in `status`."""
    job.results_status = status
    job.results_requested_at = None
    job.results_export_started_at = None
    job.results_ready_at = None
    job.results_expires_at = None
    job.results_object_key = None
    job.results_size_bytes = None
    job.results_error = None
    job.results_upload_id = None
    job.results_upload_key = None


async def _abort_upload(job: Job) -> None:
    """Abort the job's multipart upload, if any, dropping its parts. Best
    effort: if S3 can't be reached, the parts are left to the bucket's
    cleanup.
    """
    upload_id, key = job.results_upload_id, job.results_upload_key
    job.results_upload_id = None
    job.results_upload_key = None
    if upload_id and key:
        try:
            await asyncio.to_thread(storage.get_storage().abort_upload, key, upload_id)
        except Exception as exc:  # noqa: BLE001
            logger.error("results.upload.abort_failed", job_id=str(job.id), error=str(exc))


async def start_upload(job: Job, filename: str) -> str:
    """Start the multipart upload of the job's `filename` (see object_key)
    and return its id.
    An upload already in progress for the job (e.g. from a transfer that was
    restarted) is aborted. The caller commits.
    """
    if job.results_status not in _UPLOAD_FROM:
        raise ResultsStateError(f"results are {job.results_status.value}, not being exported")
    await _abort_upload(job)
    key = object_key(job, filename)
    upload_id = await asyncio.to_thread(storage.get_storage().create_upload, key)
    job.results_upload_id = upload_id
    job.results_upload_key = key
    job.results_status = ResultsStatus.EXPORTING
    # The export timeout counts from here, for a restarted transfer too.
    job.results_export_started_at = datetime.now(UTC)
    job.results_error = None
    logger.info("results.upload.started", job_id=str(job.id), key=key)
    return upload_id


def check_upload(job: Job, upload_id: str) -> str:
    """The key of the job's upload in progress, if it's `upload_id`."""
    if job.results_status != ResultsStatus.EXPORTING or job.results_upload_id != upload_id:
        raise ResultsStateError("no such upload in progress for this job")
    return job.results_upload_key


async def complete_upload(job: Job, upload_id: str, part_count: int) -> None:
    """Assemble the uploaded parts and mark the results ready. The caller
    commits. Raises ResultsStateError for an unknown upload, and
    storage.StorageError if the parts don't add up (the upload stays open,
    so missing parts can still be sent).

    Completing again once ready is a no-op, so the HPC can safely retry a
    call whose response it lost.
    """
    if job.results_status == ResultsStatus.READY:
        return
    key = check_upload(job, upload_id)
    try:
        await asyncio.to_thread(storage.get_storage().complete_upload, key, upload_id, part_count)
    except storage.UploadNotFound as exc:
        raise ResultsStateError("no such upload in progress for this job") from exc
    job.results_upload_id = None
    job.results_upload_key = None
    await mark_ready(job, key.rsplit("/", 1)[-1])


async def mark_ready(job: Job, filename: str) -> None:
    """Record that the job's archive `filename` is in the bucket. Checks
    that it really is (HEAD) and takes its size from there. The caller commits.

    Raises ResultsStateError if the job isn't waiting for an export, and
    ResultsObjectMissing if the object isn't there.
    """
    key = object_key(job, filename)
    if job.results_status not in _READY_FROM:
        raise ResultsStateError(f"results are {job.results_status.value}, not being exported")

    size = await asyncio.to_thread(storage.get_storage().head_size, key)
    if size is None:
        raise ResultsObjectMissing(f"{key} is not in the bucket")

    now = datetime.now(UTC)
    job.results_status = ResultsStatus.READY
    job.results_object_key = key
    job.results_size_bytes = size
    job.results_ready_at = now
    job.results_expires_at = now + timedelta(hours=get_settings().results_staging_ttl_hours)
    job.results_error = None
    logger.info("results.ready", job_id=str(job.id), key=key, size_bytes=size)


async def mark_failed(job: Job, error: str, upload_id: str | None = None) -> None:
    """Record that the export failed, aborting its upload if there is one.
    The caller commits.

    With `upload_id`, only that upload can fail the export: a transfer that
    was superseded by a newer request (which aborted its upload) gets
    ResultsStateError and leaves the newer export alone.
    """
    if job.results_status not in _FAILED_FROM:
        raise ResultsStateError(f"results are {job.results_status.value}, not being exported")
    if upload_id is not None and (
        job.results_status != ResultsStatus.EXPORTING or job.results_upload_id != upload_id
    ):
        raise ResultsStateError("no such upload in progress for this job")
    await _abort_upload(job)
    job.results_status = ResultsStatus.FAILED
    job.results_error = error
    logger.warning("results.failed", job_id=str(job.id), error=error)


def _fake_archive(job: Job) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        body = (
            f"Fake results for job {job.id} ({job.name}).\n"
            "HPC_DISPATCH_MODE=fake: this job never ran on the cluster.\n"
        ).encode()
        info = tarfile.TarInfo("README.txt")
        info.size = len(body)
        tar.addfile(info, io.BytesIO(body))
    return buffer.getvalue()


async def stage_fake(session_factory: async_sessionmaker, job: Job) -> None:
    """Fake mode's stand-in for the HPC upload and its callback: put a tiny
    archive in the bucket and mark the results ready, so the download flow
    can be tried locally.
    """
    filename = "results.tar.gz"
    await asyncio.to_thread(
        storage.get_storage().put_bytes, object_key(job, filename), _fake_archive(job)
    )
    async with session_factory() as db:
        fresh = await db.get(Job, job.id)
        if fresh is not None:
            await mark_ready(fresh, filename)
            await db.commit()


async def _expire_staged(db: AsyncSession, now: datetime) -> int:
    jobs = (
        await db.execute(
            select(Job).where(
                Job.results_status == ResultsStatus.READY, Job.results_expires_at <= now
            )
        )
    ).scalars().all()
    expired = 0
    for job in jobs:
        try:
            if job.results_object_key:
                await asyncio.to_thread(storage.get_storage().delete, job.results_object_key)
        except Exception as exc:  # noqa: BLE001 - try again at the next sweep
            logger.error("results.expire.delete_failed", job_id=str(job.id), error=str(exc))
            continue
        clear(job)
        await db.commit()
        expired += 1
        logger.info("results.expired", job_id=str(job.id))
    return expired


async def _fail_stale_exports(db: AsyncSession, now: datetime) -> int:
    timeout = timedelta(hours=get_settings().results_export_timeout_hours)
    jobs = (
        await db.execute(
            select(Job).where(
                Job.results_status == ResultsStatus.EXPORTING,
                Job.results_export_started_at <= now - timeout,
            )
        )
    ).scalars().all()
    for job in jobs:
        await mark_failed(job, "the export did not finish in time; try again")
    await db.commit()
    return len(jobs)


async def sweep(session_factory: async_sessionmaker) -> tuple[int, int]:
    """Delete expired archives and fail exports the HPC never reported back
    on. Returns (expired, timed out). Makes no HPC call.

    A timed-out export's upload is aborted, so parts the HPC still sends
    after that are refused.
    """
    now = datetime.now(UTC)
    async with session_factory() as db:
        expired = await _expire_staged(db, now)
        timed_out = await _fail_stale_exports(db, now)
    return expired, timed_out
