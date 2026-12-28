import itertools
import os
import tempfile
import uuid

# Must run before any `app.*` module is imported: several modules read
# settings at import time (e.g. app.db creates its engine eagerly), so env
# vars have to be in place first.
_tmp_root = tempfile.mkdtemp(prefix="af-binf-test-")
os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{_tmp_root}/test.db"
os.environ["SESSION_COOKIE_SECURE"] = "false"
os.environ["APP_SECRET_KEY"] = "test-secret"
os.environ["OIDC_CLIENT_SECRET"] = "test-oidc-secret"
os.environ["HPC_PULL_API_KEY"] = "test-pull-key"
# Pin settings tests rely on, so a developer's local .env (read by Settings)
# can't change them.
os.environ["HPC_DISPATCH_MODE"] = "ssh"
os.environ["JOB_QUOTA_MAX_SUBMISSIONS"] = "5"
os.environ["JOB_QUOTA_WINDOW_HOURS"] = "24"
os.environ["HPC_QUEUE_MAX_DEPTH"] = "200"
# Results staging on, against the in-memory FakeStorage below (the endpoint
# is never reached).
os.environ["S3_ENDPOINT_URL"] = "http://seaweedfs.internal:8333"
os.environ["BACKEND_PUBLIC_BASE_URL"] = "https://af.example.com"
os.environ["RESULTS_DOWNLOAD_BASE_URL"] = ""
os.environ["S3_ACCESS_KEY_ID"] = "test-access-key"
os.environ["S3_SECRET_ACCESS_KEY"] = "test-secret-key"
os.environ["S3_RESULTS_BUCKET"] = "af-results"
os.environ["RESULTS_MAX_STAGED_PER_USER"] = "2"
os.environ["RESULTS_STAGING_TTL_HOURS"] = "48"

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

import app.auth.session as session_module
from app.db import Base
from app.db import engine as app_engine
from app.models.user import User


@pytest_asyncio.fixture(autouse=True)
async def _fresh_schema():
    async with app_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield
    async with app_engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)


@pytest.fixture
def fake_redis():
    import fakeredis.aioredis

    redis_client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    return redis_client


@pytest_asyncio.fixture(autouse=True)
async def _patch_redis(fake_redis, monkeypatch):
    monkeypatch.setattr(session_module, "get_redis", lambda: fake_redis)
    yield


class FakeHPC:
    """Stand-in for app.hpc.HPCConnection, so dispatcher tests never touch a
    real cluster.

    Records each dispatched job id and returns fake dispatch-script stdout.
    Set `.fail_next` to an exception to raise it on the next dispatch.

    For status checks, set `.hpc_statuses[str(job_id)]` to what the HPC
    reports (missing IDs come back as "not_found"); each call's version and
    IDs are recorded in `.status_calls`. Set `.status_fail_next` to raise on
    the next call, or `.status_fail_versions` to always raise for a version.
    """

    def __init__(self) -> None:
        self.calls: list[uuid.UUID] = []
        self.fail_next: Exception | None = None
        self.closed = 0
        self._counter = itertools.count(1)
        self.hpc_statuses: dict[str, dict] = {}
        self.status_calls: list[tuple] = []
        self.status_fail_next: Exception | None = None
        self.status_fail_versions: set = set()
        self.export_calls: list[tuple] = []
        self.export_fail_next: Exception | None = None
        # Every dispatch/export call in order, as ("dispatch" | "export", job_id).
        self.sequence: list[tuple[str, uuid.UUID]] = []

    def get_status(self, version, job_ids: list[str]) -> list[dict]:
        self.status_calls.append((version, list(job_ids)))
        if self.status_fail_next is not None:
            exc, self.status_fail_next = self.status_fail_next, None
            raise exc
        if version in self.status_fail_versions:
            raise RuntimeError(f"status script failed for {version.value}")
        return [
            {
                "submission_id": i,
                "status": "not_found",
                "error": None,
                **self.hpc_statuses.get(i, {}),
            }
            for i in job_ids
        ]

    def dispatch(self, job) -> str:
        self.calls.append(job.id)
        self.sequence.append(("dispatch", job.id))
        if self.fail_next is not None:
            exc, self.fail_next = self.fail_next, None
            raise exc
        return f"dispatched fake-{next(self._counter)}"

    def export_results(self, job) -> str:
        self.export_calls.append(job.id)
        self.sequence.append(("export", job.id))
        if self.export_fail_next is not None:
            exc, self.export_fail_next = self.export_fail_next, None
            raise exc
        return "transfer job 123"

    def close_if_idle(self, idle_seconds: float) -> None:
        pass

    def close(self) -> None:
        self.closed += 1


@pytest.fixture
def fake_hpc() -> FakeHPC:
    return FakeHPC()


class FakeStorage:
    """In-memory stand-in for app.storage.ResultsStorage: `.objects` maps key
    to bytes, `.uploads` maps upload id to (key, {part number: bytes}).
    """

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.uploads: dict[str, tuple[str, dict[int, bytes]]] = {}
        self.deleted: list[str] = []
        self.aborted: list[str] = []
        self.fail_delete: Exception | None = None
        self.open_streams = 0
        self._ids = itertools.count(1)

    def head_size(self, key: str) -> int | None:
        data = self.objects.get(key)
        return None if data is None else len(data)

    def delete(self, key: str) -> None:
        if self.fail_delete is not None:
            raise self.fail_delete
        self.deleted.append(key)
        self.objects.pop(key, None)

    def create_upload(self, key: str) -> str:
        upload_id = f"upload-{next(self._ids)}"
        self.uploads[upload_id] = (key, {})
        return upload_id

    def complete_upload(self, key: str, upload_id: str, expected_parts: int) -> None:
        from app.storage import StorageError, UploadNotFound

        if upload_id not in self.uploads:
            raise UploadNotFound(upload_id)
        upload_key, parts = self.uploads[upload_id]
        if len(parts) != expected_parts:
            raise StorageError(
                f"{len(parts)} parts were received, but the upload has {expected_parts}"
            )
        self.objects[upload_key] = b"".join(parts[n] for n in sorted(parts))
        del self.uploads[upload_id]

    def abort_upload(self, key: str, upload_id: str) -> None:
        self.aborted.append(upload_id)
        self.uploads.pop(upload_id, None)

    def put_bytes(self, key: str, data: bytes) -> None:
        self.objects[key] = data

    async def upload_part(self, key, upload_id, part_number, body, length) -> str:
        from app.storage import UploadNotFound

        data = b"".join([chunk async for chunk in body])
        if upload_id not in self.uploads:
            raise UploadNotFound(upload_id)
        self.uploads[upload_id][1][part_number] = data
        return f'"etag-{part_number}"'

    async def open_stream(self, key, *, head=False, range_header=None, if_range=None):
        from app.storage import ObjectStream

        data = self.objects.get(key)
        if data is None:
            return None
        status, headers = 200, {"accept-ranges": "bytes"}
        if range_header:  # only "bytes=a-b" / "bytes=a-", enough for the tests
            start, _, end = range_header.removeprefix("bytes=").partition("-")
            start, end = int(start), int(end) if end else len(data) - 1
            headers["content-range"] = f"bytes {start}-{end}/{len(data)}"
            data, status = data[start : end + 1], 206
        headers["content-length"] = str(len(data))
        self.open_streams += 1

        async def body():
            for i in range(0, len(data), 4):
                yield data[i : i + 4]

        async def aclose():
            self.open_streams -= 1

        return ObjectStream(status, headers, body(), aclose)


@pytest.fixture(autouse=True)
def fake_storage(monkeypatch) -> FakeStorage:
    import app.storage as storage_module

    fake = FakeStorage()
    monkeypatch.setattr(storage_module, "get_storage", lambda: fake)
    return fake


@pytest_asyncio.fixture
async def client():
    from app.main import app

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test/api") as ac:
        yield ac


@pytest_asyncio.fixture
async def db_session():
    from app.db import AsyncSessionLocal

    async with AsyncSessionLocal() as session:
        yield session


@pytest_asyncio.fixture
async def test_user(db_session) -> User:
    user = User(
        sso_subject=f"sub-{uuid.uuid4()}",
        email="researcher@example.com",
        display_name="Test Researcher",
    )
    db_session.add(user)
    await db_session.commit()
    await db_session.refresh(user)
    return user


@pytest_asyncio.fixture
async def authed_client(client, test_user):
    """An AsyncClient with a real session cookie for `test_user`, plus a
    primed CSRF cookie so tests can send the matching `X-CSRF-Token` header
    on POST/PATCH/DELETE (double-submit pattern, see app/auth/csrf.py)."""
    session_id = await session_module.create_session(test_user.id)
    settings = session_module.get_settings()
    client.cookies.set(settings.session_cookie_name, session_id)

    # Any response issues a CSRF cookie if one isn't set yet.
    await client.get("/auth/me")
    csrf_token = client.cookies.get(settings.csrf_cookie_name)
    client.headers[settings.csrf_header_name] = csrf_token

    yield client
