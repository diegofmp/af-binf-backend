import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import get_settings
from app.db import AsyncSessionLocal
from app.db import engine as app_engine
from app.dispatcher import LeaderLock, Outcome, export_next, run
from app.hpc import ExportScriptError, HPCUnavailableError
from app.models.job import Job, JobStatus, JobVersion, ResultsStatus
from app.models.user import User
from app.results import aware, sweep

INPUT = {"general": {"sampleId": "s"}}
PULL_KEY = {"Authorization": "Bearer test-pull-key"}


async def _job(
    db,
    user: User,
    *,
    status=JobStatus.COMPLETED,
    results_status=ResultsStatus.NONE,
    sample_id="my_sample",
    minutes=0,
    **fields,
) -> Job:
    job = Job(
        user_id=user.id,
        version=JobVersion.AF2,
        name="job",
        sample_id=sample_id,
        status=status,
        input_payload=INPUT,
        results_status=results_status,
        results_requested_at=datetime.now(UTC) + timedelta(minutes=minutes),
        **fields,
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)
    return job


async def _other_user(db) -> User:
    user = User(sso_subject=f"sub-{uuid.uuid4()}", email="other@example.com", display_name="O")
    db.add(user)
    await db.commit()
    await db.refresh(user)
    return user


async def _reload(job: Job) -> Job:
    async with AsyncSessionLocal() as db:
        return await db.get(Job, job.id)


def _close_to(value: str | datetime, expected: datetime, tolerance=timedelta(seconds=10)) -> bool:
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return abs(aware(value) - expected) < tolerance


# --- POST /jobs/{id}/results ---


async def test_request_results_for_completed_job(authed_client, test_user, db_session):
    job = await _job(db_session, test_user)

    resp = await authed_client.post(f"/jobs/{job.id}/results")

    assert resp.status_code == 202
    assert resp.json()["status"] == "requested"
    assert _close_to(resp.json()["requested_at"], datetime.now(UTC))
    body = (await authed_client.get(f"/jobs/{job.id}")).json()
    assert body["results"]["status"] == "requested"


async def test_request_results_again_changes_nothing(authed_client, test_user, db_session):
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)

    resp = await authed_client.post(f"/jobs/{job.id}/results")

    assert resp.status_code == 200
    assert resp.json()["status"] == "exporting"


@pytest.mark.parametrize("job_status", [JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.FAILED])
async def test_request_results_requires_completed_job(
    authed_client, test_user, db_session, job_status
):
    job = await _job(db_session, test_user, status=job_status)

    resp = await authed_client.post(f"/jobs/{job.id}/results")

    assert resp.status_code == 409
    assert (await _reload(job)).results_status == ResultsStatus.NONE


async def test_request_results_for_another_users_job_is_not_found(authed_client, db_session):
    job = await _job(db_session, await _other_user(db_session))

    assert (await authed_client.post(f"/jobs/{job.id}/results")).status_code == 404
    assert (await authed_client.get(f"/jobs/{job.id}/results/download")).status_code == 404


async def test_request_results_after_failure_starts_over(authed_client, test_user, db_session):
    job = await _job(
        db_session, test_user, results_status=ResultsStatus.FAILED, results_error="boom"
    )

    resp = await authed_client.post(f"/jobs/{job.id}/results")

    assert resp.status_code == 202
    assert resp.json()["status"] == "requested"
    assert resp.json()["error"] is None


async def test_staging_limit_per_user(authed_client, test_user, db_session):
    # Limit is 2 (conftest). Ready and in-progress count; failed and other
    # users' don't.
    await _job(db_session, test_user, results_status=ResultsStatus.READY)
    await _job(db_session, test_user, results_status=ResultsStatus.FAILED)
    await _job(db_session, await _other_user(db_session), results_status=ResultsStatus.READY)
    first = await _job(db_session, test_user)
    second = await _job(db_session, test_user)

    assert (await authed_client.post(f"/jobs/{first.id}/results")).status_code == 202
    resp = await authed_client.post(f"/jobs/{second.id}/results")

    assert resp.status_code == 429
    assert (await _reload(second)).results_status == ResultsStatus.NONE


async def test_results_endpoints_off_without_s3(authed_client, test_user, db_session, monkeypatch):
    monkeypatch.setattr(get_settings(), "s3_endpoint_url", None)
    job = await _job(db_session, test_user)

    assert (await authed_client.post(f"/jobs/{job.id}/results")).status_code == 503
    assert (await authed_client.get(f"/jobs/{job.id}/results/download")).status_code == 503
    resp = await authed_client.post(
        f"/hpc/jobs/{job.id}/results/uploads", json={"filename": "r.tar"}, headers=PULL_KEY
    )
    assert resp.status_code == 503


# --- HPC upload (proxied multipart) ---


def _uploads(job) -> str:
    return f"/hpc/jobs/{job.id}/results/uploads"


async def _start(client, job, filename="results.tar"):
    return await client.post(_uploads(job), json={"filename": filename}, headers=PULL_KEY)


async def _put_part(client, job, upload_id, n, data: bytes):
    return await client.put(
        f"{_uploads(job)}/{upload_id}/parts/{n}",
        content=data,
        headers={**PULL_KEY, "Content-Type": "application/octet-stream"},
    )


async def _complete(client, job, upload_id, part_count):
    return await client.post(
        f"{_uploads(job)}/{upload_id}/complete", json={"part_count": part_count}, headers=PULL_KEY
    )


async def test_upload_in_parts_stages_archive(client, test_user, db_session, fake_storage):
    job = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED)

    # No CSRF token needed anywhere here: the HPC has no cookies.
    resp = await _start(client, job)
    assert resp.status_code == 201
    upload_id = resp.json()["upload_id"]
    assert resp.json()["max_part_bytes"] == get_settings().results_upload_max_part_bytes
    assert (await _reload(job)).results_status == ResultsStatus.EXPORTING

    # Out of order, and a retried part replaces the first attempt.
    assert (await _put_part(client, job, upload_id, 2, b"world")).status_code == 200
    assert (await _put_part(client, job, upload_id, 1, b"oops")).status_code == 200
    resp = await _put_part(client, job, upload_id, 1, b"hello ")
    assert resp.json() == {"part_number": 1, "size_bytes": 6}

    resp = await _complete(client, job, upload_id, 2)

    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ready"
    assert body["size_bytes"] == 11
    assert _close_to(body["expires_at"], datetime.now(UTC) + timedelta(hours=48))
    assert fake_storage.objects[f"af2/{job.id}.tar"] == b"hello world"
    job = await _reload(job)
    assert job.results_object_key == f"af2/{job.id}.tar"
    assert job.results_upload_id is None

    # A retried complete (lost response) is fine.
    assert (await _complete(client, job, upload_id, 2)).status_code == 200


async def test_complete_refused_when_a_part_is_missing(client, test_user, db_session):
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    upload_id = (await _start(client, job)).json()["upload_id"]
    await _put_part(client, job, upload_id, 1, b"a")

    resp = await _complete(client, job, upload_id, 2)
    assert resp.status_code == 409
    assert "1 parts were received" in resp.json()["detail"]

    # Still open: send the missing part and complete again.
    await _put_part(client, job, upload_id, 2, b"b")
    assert (await _complete(client, job, upload_id, 2)).json()["status"] == "ready"


async def test_new_upload_replaces_the_one_in_progress(
    client, test_user, db_session, fake_storage
):
    # e.g. the transfer job was restarted.
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    old = (await _start(client, job)).json()["upload_id"]
    new = (await _start(client, job, "results.tar.gz")).json()["upload_id"]

    assert fake_storage.aborted == [old]
    assert (await _put_part(client, job, old, 1, b"x")).status_code == 409
    assert (await _put_part(client, job, new, 1, b"x")).status_code == 200
    assert (await _complete(client, job, old, 1)).status_code == 409
    assert (await _complete(client, job, new, 1)).status_code == 200
    assert (await _reload(job)).results_object_key == f"af2/{job.id}.tar.gz"


async def test_upload_may_start_after_export_looked_failed(client, test_user, db_session):
    # e.g. the SSH connection dropped after the export script was sent.
    job = await _job(
        db_session, test_user, results_status=ResultsStatus.FAILED, results_error="timed out"
    )

    assert (await _start(client, job)).status_code == 201
    job = await _reload(job)
    assert job.results_status == ResultsStatus.EXPORTING
    assert job.results_error is None


@pytest.mark.parametrize("results_status", [ResultsStatus.NONE, ResultsStatus.READY])
async def test_upload_refused_when_no_export_pending(
    client, test_user, db_session, results_status
):
    job = await _job(db_session, test_user, results_status=results_status)

    assert (await _start(client, job)).status_code == 409
    assert (await _reload(job)).results_status == results_status


@pytest.mark.parametrize("filename", ["../x.tar", "a/b.tar", "", ".hidden", "x" * 201])
async def test_upload_rejects_bad_filenames(client, test_user, db_session, filename):
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)

    assert (await _start(client, job, filename)).status_code == 422


async def test_part_needs_length_and_size_limit(client, test_user, db_session, monkeypatch):
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    upload_id = (await _start(client, job)).json()["upload_id"]
    url = f"{_uploads(job)}/{upload_id}/parts/1"

    async def chunked():
        yield b"no length"

    resp = await client.put(url, content=chunked(), headers=PULL_KEY)
    assert resp.status_code == 411

    monkeypatch.setattr(get_settings(), "results_upload_max_part_bytes", 4)
    assert (await _put_part(client, job, upload_id, 1, b"12345")).status_code == 413
    assert (await _put_part(client, job, upload_id, 0, b"1")).status_code == 422
    assert (await _put_part(client, job, upload_id, 10_001, b"1")).status_code == 422


async def test_hpc_endpoints_require_api_key(client, test_user, db_session):
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    calls = [
        ("POST", _uploads(job), {"json": {"filename": "r.tar"}}),
        ("PUT", f"{_uploads(job)}/u/parts/1", {"content": b"x"}),
        ("POST", f"{_uploads(job)}/u/complete", {"json": {"part_count": 1}}),
        ("POST", f"/hpc/jobs/{job.id}/results/failed", {"json": {"error": "x"}}),
    ]
    for method, url, kwargs in calls:
        assert (await client.request(method, url, **kwargs)).status_code == 401
        resp = await client.request(
            method, url, headers={"Authorization": "Bearer wrong"}, **kwargs
        )
        assert resp.status_code == 401


async def test_failed_callback_aborts_upload(client, test_user, db_session, fake_storage):
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    upload_id = (await _start(client, job)).json()["upload_id"]
    url = f"/hpc/jobs/{job.id}/results/failed"

    resp = await client.post(url, json={"error": "output directory not found"}, headers=PULL_KEY)

    assert resp.status_code == 200
    assert resp.json()["status"] == "failed"
    assert resp.json()["error"] == "output directory not found"
    assert fake_storage.aborted == [upload_id]
    assert (await _put_part(client, job, upload_id, 1, b"x")).status_code == 409
    # Only an export in progress can fail.
    assert (await client.post(url, json={"error": "again"}, headers=PULL_KEY)).status_code == 409


async def test_failed_callback_with_current_upload_id(
    client, test_user, db_session, fake_storage
):
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    upload_id = (await _start(client, job)).json()["upload_id"]

    resp = await client.post(
        f"/hpc/jobs/{job.id}/results/failed",
        json={"error": "tar failed", "upload_id": upload_id},
        headers=PULL_KEY,
    )

    assert resp.status_code == 200
    assert resp.json()["status"] == "failed"
    assert fake_storage.aborted == [upload_id]


async def test_superseded_transfer_cannot_fail_the_newer_export(
    client, test_user, db_session, fake_storage
):
    # The user requested the results again while the old transfer still ran:
    # the new upload aborted the old one, whose parts then get 409. Its
    # failure report must not touch the new export.
    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    old = (await _start(client, job)).json()["upload_id"]
    new = (await _start(client, job)).json()["upload_id"]

    resp = await client.post(
        f"/hpc/jobs/{job.id}/results/failed",
        json={"error": "uploading a part failed", "upload_id": old},
        headers=PULL_KEY,
    )

    assert resp.status_code == 409
    assert fake_storage.aborted == [old]
    reloaded = await _reload(job)
    assert reloaded.results_status == ResultsStatus.EXPORTING
    assert reloaded.results_upload_id == new
    assert reloaded.results_error is None
    assert (await _put_part(client, job, new, 1, b"x")).status_code == 200
    assert (await _complete(client, job, new, 1)).json()["status"] == "ready"


async def test_failed_callback_with_upload_id_before_any_upload(
    client, test_user, db_session
):
    # Requested, no upload started: an upload_id can't be the current one.
    job = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED)

    resp = await client.post(
        f"/hpc/jobs/{job.id}/results/failed",
        json={"error": "x", "upload_id": "stale"},
        headers=PULL_KEY,
    )

    assert resp.status_code == 409
    assert (await _reload(job)).results_status == ResultsStatus.REQUESTED


# --- download: GET /jobs/{id}/results/download, then the link ---


async def _ready_job(db, user, fake_storage, *, expires_in=timedelta(hours=48), **fields):
    job = await _job(db, user, results_status=ResultsStatus.READY, **fields)
    key = f"af2/{job.id}.tar.gz"
    fake_storage.objects[key] = b"0123456789"
    job.results_object_key = key
    job.results_ready_at = datetime.now(UTC)
    job.results_expires_at = datetime.now(UTC) + expires_in
    await db.commit()
    return job


@pytest_asyncio.fixture
async def anonymous_client():
    """No session, no cookies: like `wget` on a workstation."""
    from app.main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="https://af.example.com") as c:
        yield c


async def _link(authed_client, job) -> dict:
    resp = await authed_client.get(f"/jobs/{job.id}/results/download")
    assert resp.status_code == 200, resp.text
    return resp.json()


async def test_download_link_streams_archive_without_session(
    authed_client, anonymous_client, test_user, db_session, fake_storage
):
    job = await _ready_job(db_session, test_user, fake_storage, sample_id="my sample/1")

    body = await _link(authed_client, job)

    assert body["filename"] == f"my_sample_1_{job.id.hex[:8]}.tar.gz"
    assert body["size_bytes"] == 10
    assert body["url"].startswith("https://af.example.com/api/results/")
    assert body["url"].endswith("/" + body["filename"])
    assert _close_to(body["url_expires_at"], datetime.now(UTC) + timedelta(seconds=900))

    resp = await anonymous_client.get(body["url"])

    assert resp.status_code == 200
    assert resp.content == b"0123456789"
    assert resp.headers["content-disposition"] == f'attachment; filename="{body["filename"]}"'
    assert resp.headers["content-length"] == "10"
    assert resp.headers["cache-control"] == "private, no-store"
    assert fake_storage.open_streams == 0  # closed after the download


async def test_download_link_supports_range_and_head(
    authed_client, anonymous_client, test_user, db_session, fake_storage
):
    job = await _ready_job(db_session, test_user, fake_storage)
    url = (await _link(authed_client, job))["url"]

    resp = await anonymous_client.get(url, headers={"Range": "bytes=4-"})
    assert resp.status_code == 206
    assert resp.content == b"456789"
    assert resp.headers["content-range"] == "bytes 4-9/10"

    resp = await anonymous_client.head(url)
    assert resp.status_code == 200
    assert resp.content == b""
    assert resp.headers["content-length"] == "10"
    assert fake_storage.open_streams == 0


async def test_download_link_never_outlives_the_archive(
    authed_client, test_user, db_session, fake_storage
):
    job = await _ready_job(db_session, test_user, fake_storage, expires_in=timedelta(minutes=2))

    body = await _link(authed_client, job)

    assert _close_to(body["url_expires_at"], datetime.now(UTC) + timedelta(minutes=2))


async def test_download_link_refused_when_tampered_or_expired(
    anonymous_client, test_user, db_session, fake_storage
):
    from app.results import download_url

    job = await _ready_job(db_session, test_user, fake_storage)
    good = download_url(job, datetime.now(UTC) + timedelta(minutes=5))
    token = good.split("/")[-2]
    tampered = good.replace(token, token[:-2] + ("AA" if token[-2:] != "AA" else "BB"))
    expired = download_url(job, datetime.now(UTC) - timedelta(seconds=1))

    assert (await anonymous_client.get(good)).status_code == 200
    assert (await anonymous_client.get(tampered)).status_code == 403
    assert (await anonymous_client.get(expired)).status_code == 403


async def test_download_link_gone_once_archive_expired(
    authed_client, anonymous_client, test_user, db_session, fake_storage
):
    job = await _ready_job(db_session, test_user, fake_storage)
    url = (await _link(authed_client, job))["url"]
    await sweep_expired_now(job)

    assert (await anonymous_client.get(url)).status_code == 410


async def sweep_expired_now(job):
    async with AsyncSessionLocal() as db:
        fresh = await db.get(Job, job.id)
        fresh.results_expires_at = datetime.now(UTC) - timedelta(seconds=1)
        await db.commit()
    await sweep(AsyncSessionLocal)


async def test_download_link_limits_concurrent_downloads(
    authed_client, anonymous_client, test_user, db_session, fake_storage, monkeypatch
):
    from app.api import files

    job = await _ready_job(db_session, test_user, fake_storage)
    url = (await _link(authed_client, job))["url"]
    monkeypatch.setattr(get_settings(), "results_max_concurrent_downloads", 1)
    monkeypatch.setattr(files, "_active_downloads", 1)

    resp = await anonymous_client.get(url)

    assert resp.status_code == 503
    assert resp.headers["retry-after"] == "30"


async def test_download_refused_unless_ready(authed_client, test_user, db_session, fake_storage):
    exporting = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    expired = await _ready_job(
        db_session, test_user, fake_storage, expires_in=timedelta(minutes=-1)
    )

    for job in (exporting, expired):
        resp = await authed_client.get(f"/jobs/{job.id}/results/download")
        assert resp.status_code == 409


async def test_download_resets_when_object_is_gone(
    authed_client, test_user, db_session, fake_storage
):
    job = await _ready_job(db_session, test_user, fake_storage)
    fake_storage.objects.clear()

    resp = await authed_client.get(f"/jobs/{job.id}/results/download")

    assert resp.status_code == 409
    job = await _reload(job)
    assert job.results_status == ResultsStatus.NONE
    assert job.results_object_key is None


# --- dispatcher: export_next ---


async def test_export_next_idle(fake_hpc):
    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.IDLE
    assert fake_hpc.export_calls == []


async def test_export_next_runs_oldest_request(test_user, db_session, fake_hpc):
    later = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED, minutes=1)
    first = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED, minutes=0)
    await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING, minutes=-1)

    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.SUBMITTED

    assert fake_hpc.export_calls == [first.id]
    first = await _reload(first)
    assert first.results_status == ResultsStatus.EXPORTING
    assert _close_to(first.results_export_started_at, datetime.now(UTC))
    assert (await _reload(later)).results_status == ResultsStatus.REQUESTED


async def test_export_next_keeps_request_when_hpc_unavailable(test_user, db_session, fake_hpc):
    job = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED)
    fake_hpc.export_fail_next = HPCUnavailableError("down")

    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.HPC_UNAVAILABLE
    assert (await _reload(job)).results_status == ResultsStatus.REQUESTED

    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.SUBMITTED
    assert (await _reload(job)).results_status == ResultsStatus.EXPORTING


@pytest.mark.parametrize(
    "error", [ExportScriptError("export failed (exit 3): no output"), TimeoutError("timed out")]
)
async def test_export_next_fails_request_when_script_fails(test_user, db_session, fake_hpc, error):
    job = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED)
    fake_hpc.export_fail_next = error

    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.FAILED

    job = await _reload(job)
    assert job.results_status == ResultsStatus.FAILED
    assert job.results_error == str(error)
    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.IDLE


async def test_export_next_does_not_undo_an_early_callback(test_user, db_session, fake_hpc):
    # The upload finished and called back before the export script returned.
    job = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED)

    def export_and_call_back(job_):
        async def mark_ready():
            async with AsyncSessionLocal() as db:
                fresh = await db.get(Job, job_.id)
                fresh.results_status = ResultsStatus.READY
                await db.commit()

        asyncio.run_coroutine_threadsafe(mark_ready(), loop).result()
        return "ok"

    loop = asyncio.get_running_loop()
    fake_hpc.export_results = export_and_call_back

    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.SUBMITTED
    assert (await _reload(job)).results_status == ResultsStatus.READY


async def test_export_next_in_fake_mode_stages_dummy_archive(
    test_user, db_session, fake_hpc, fake_storage, monkeypatch
):
    monkeypatch.setattr(get_settings(), "hpc_dispatch_mode", "fake")
    job = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED)

    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.SUBMITTED

    job = await _reload(job)
    assert job.results_status == ResultsStatus.READY
    assert job.results_object_key == f"af2/{job.id}.tar.gz"
    assert fake_storage.objects[job.results_object_key][:2] == b"\x1f\x8b"  # gzip


async def test_export_next_off_without_s3(test_user, db_session, fake_hpc, monkeypatch):
    monkeypatch.setattr(get_settings(), "s3_endpoint_url", None)
    await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED)

    assert await export_next(AsyncSessionLocal, fake_hpc) is Outcome.IDLE
    assert fake_hpc.export_calls == []


# --- sweep ---


async def test_sweep_deletes_expired_archives(test_user, db_session, fake_storage):
    expired = await _ready_job(
        db_session, test_user, fake_storage, expires_in=timedelta(minutes=-1)
    )
    fresh = await _ready_job(db_session, test_user, fake_storage)

    assert await sweep(AsyncSessionLocal) == (1, 0)

    assert fake_storage.deleted == [f"af2/{expired.id}.tar.gz"]
    expired = await _reload(expired)
    assert expired.results_status == ResultsStatus.NONE
    assert expired.results_object_key is None
    assert expired.results_expires_at is None
    assert (await _reload(fresh)).results_status == ResultsStatus.READY


async def test_sweep_keeps_archive_when_delete_fails(test_user, db_session, fake_storage):
    job = await _ready_job(db_session, test_user, fake_storage, expires_in=timedelta(minutes=-1))
    fake_storage.fail_delete = RuntimeError("s3 down")

    assert await sweep(AsyncSessionLocal) == (0, 0)
    assert (await _reload(job)).results_status == ResultsStatus.READY


async def test_sweep_fails_exports_that_timed_out(test_user, db_session):
    now = datetime.now(UTC)
    stale = await _job(
        db_session,
        test_user,
        results_status=ResultsStatus.EXPORTING,
        results_export_started_at=now - timedelta(hours=25),
    )
    recent = await _job(
        db_session,
        test_user,
        results_status=ResultsStatus.EXPORTING,
        results_export_started_at=now - timedelta(hours=1),
    )

    assert await sweep(AsyncSessionLocal) == (0, 1)

    stale = await _reload(stale)
    assert stale.results_status == ResultsStatus.FAILED
    assert "did not finish in time" in stale.results_error
    assert (await _reload(recent)).results_status == ResultsStatus.EXPORTING


# --- run loop ---


async def test_run_alternates_exports_and_dispatches(test_user, db_session, fake_hpc, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "hpc_dispatch_min_interval_seconds", 0.01)
    monkeypatch.setattr(settings, "hpc_dispatch_poll_interval_seconds", 0.01)
    e1 = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED, minutes=0)
    e2 = await _job(db_session, test_user, results_status=ResultsStatus.REQUESTED, minutes=1)
    t0 = datetime.now(UTC) - timedelta(minutes=5)
    d1 = await _job(db_session, test_user, status=JobStatus.QUEUED, created_at=t0)
    d2 = await _job(
        db_session, test_user, status=JobStatus.QUEUED, created_at=t0 + timedelta(minutes=1)
    )

    stop = asyncio.Event()
    task = asyncio.create_task(run(stop, AsyncSessionLocal, fake_hpc, LeaderLock(app_engine)))
    try:
        async with asyncio.timeout(5):
            while len(fake_hpc.sequence) < 4:
                await asyncio.sleep(0.01)
    finally:
        stop.set()
        await task

    assert fake_hpc.sequence == [
        ("export", e1.id),
        ("dispatch", d1.id),
        ("export", e2.id),
        ("dispatch", d2.id),
    ]


async def test_sweep_aborts_upload_of_timed_out_export(test_user, db_session, fake_storage):
    job = await _job(
        db_session,
        test_user,
        results_status=ResultsStatus.EXPORTING,
        results_export_started_at=datetime.now(UTC) - timedelta(hours=25),
    )
    upload_id = fake_storage.create_upload(f"af2/{job.id}.tar")
    job.results_upload_id = upload_id
    job.results_upload_key = f"af2/{job.id}.tar"
    await db_session.commit()

    assert await sweep(AsyncSessionLocal) == (0, 1)

    assert fake_storage.aborted == [upload_id]
    assert (await _reload(job)).results_upload_id is None


async def test_download_link_is_bound_to_its_archive(
    authed_client, anonymous_client, test_user, db_session, fake_storage
):
    job = await _ready_job(db_session, test_user, fake_storage)
    url = (await _link(authed_client, job))["url"]
    # Staged again since, under another name.
    job.results_object_key = f"af2/{job.id}.zip"
    fake_storage.objects[job.results_object_key] = b"x"
    await db_session.commit()

    assert (await anonymous_client.get(url)).status_code == 410


async def test_archive_key_is_the_job_id_under_its_version_folder(test_user, db_session):
    from app.results import object_key

    af2 = await _job(db_session, test_user)
    af3 = await _job(db_session, test_user)
    af3.version = JobVersion.AF3

    # Only the uploaded file name's extension is kept.
    assert object_key(af2, "results.tar") == f"af2/{af2.id}.tar"
    assert object_key(af3, "output.tar.gz") == f"af3/{af3.id}.tar.gz"
    assert object_key(af2, "results") == f"af2/{af2.id}"


async def test_download_name_keeps_the_extension_of_older_keys(
    authed_client, test_user, db_session, fake_storage
):
    # Archives staged before the flat layout (`<version>/<job_id>/<filename>`)
    # still download under the usual name until they expire.
    job = await _ready_job(db_session, test_user, fake_storage)
    job.results_object_key = f"af2/{job.id}/results.tar.gz"
    fake_storage.objects[job.results_object_key] = b"x"
    await db_session.commit()

    body = await _link(authed_client, job)

    assert body["filename"].endswith(f"_{job.id.hex[:8]}.tar.gz")


async def test_part_refused_by_storage_is_a_bad_gateway(
    client, test_user, db_session, fake_storage, monkeypatch
):
    from app.storage import StorageError

    job = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)
    upload_id = (await _start(client, job)).json()["upload_id"]

    async def refuse(*args, **kwargs):
        raise StorageError("S3 refused part 1 (500)")

    monkeypatch.setattr(fake_storage, "upload_part", refuse)

    resp = await _put_part(client, job, upload_id, 1, b"x")

    assert resp.status_code == 502
    assert "refused" in resp.json()["detail"]


async def test_jobs_list_shows_results_status(authed_client, test_user, db_session):
    ready = await _job(db_session, test_user, results_status=ResultsStatus.READY)
    exporting = await _job(db_session, test_user, results_status=ResultsStatus.EXPORTING)

    items = (await authed_client.get("/jobs")).json()["items"]

    by_id = {item["id"]: item["results_status"] for item in items}
    assert by_id == {str(ready.id): "ready", str(exporting.id): "exporting"}


# --- S3 behind a private CA ---


def _write_ca_pem(path) -> str:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-private-ca")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return str(path)


def test_storage_trusts_the_configured_ca(tmp_path, monkeypatch):
    import ssl

    from app.storage import ResultsStorage

    ca = _write_ca_pem(tmp_path / "ca.crt")
    monkeypatch.setattr(get_settings(), "s3_ca_bundle", ca)

    storage = ResultsStorage()

    assert storage._client._endpoint.http_session._verify == ca  # boto3
    assert isinstance(storage._tls, ssl.SSLContext)  # httpx streaming
    assert [c["subject"] for c in storage._tls.get_ca_certs()] == [
        ((("commonName", "test-private-ca"),),)
    ]


def test_storage_uses_system_cas_by_default():
    from app.storage import ResultsStorage

    storage = ResultsStorage()

    assert storage._client._endpoint.http_session._verify is True
    assert storage._tls is True


def test_missing_ca_bundle_fails_at_startup():
    from pydantic import ValidationError

    from app.config import Settings

    with pytest.raises(ValidationError, match="S3_CA_BUNDLE"):
        Settings(s3_ca_bundle="/does/not/exist.pem")
