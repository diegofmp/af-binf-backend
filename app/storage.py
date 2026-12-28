"""S3 (SeaweedFS) access for staged results archives.

The bucket is only reachable from the backend: neither the HPC nor users'
browsers talk to it. So result bytes pass through the API in both
directions, streamed, never held in memory or written to the pod's disk:

  - in: the HPC sends an archive in parts (app.api.hpc); each part is
    streamed into one part of an S3 multipart upload (`upload_part`).
  - out: a download (app.api.files) streams the object back
    (`open_stream`), with Range passed through so downloads can resume.

The streaming calls go over httpx to URLs presigned against the internal
endpoint, so they're async end to end. The other calls are plain boto3 and
block: call them off the event loop, e.g. via `asyncio.to_thread`.

Tests replace `get_storage` with an in-memory fake (tests/conftest.py).
"""

import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from functools import lru_cache

import boto3
import httpx
from botocore.client import Config
from botocore.exceptions import ClientError

from app.config import get_settings

_NOT_FOUND_CODES = {"404", "NoSuchKey", "NotFound", "NoSuchBucket", "NoSuchUpload"}
# Response headers passed on to the downloading client.
_PASSTHROUGH_HEADERS = ("content-length", "content-range", "accept-ranges", "etag", "last-modified")
# How long a presigned internal URL is valid. It's used right away, by us.
_PRESIGN_SECONDS = 300
_STREAM_CHUNK_BYTES = 1024 * 1024


class StorageError(RuntimeError):
    """S3 answered with something unexpected (or not at all)."""


class UploadNotFound(Exception):
    """The multipart upload doesn't exist (any more): aborted or completed."""


@dataclass
class ObjectStream:
    """An open GET (or HEAD) on an object. `body` yields its bytes; call
    `aclose` when done (safe to call more than once).
    """

    status_code: int  # 200, 206 (range) or 416 (range not satisfiable)
    headers: dict[str, str]
    body: AsyncIterator[bytes]
    aclose: Callable[[], Awaitable[None]]


def _not_found(exc: ClientError) -> bool:
    return exc.response.get("Error", {}).get("Code") in _NOT_FOUND_CODES


class ResultsStorage:
    def __init__(self) -> None:
        settings = get_settings()
        self.bucket = settings.s3_results_bucket
        ca_bundle = settings.s3_ca_bundle
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            region_name=settings.s3_region,
            aws_access_key_id=settings.s3_access_key_id,
            aws_secret_access_key=settings.s3_secret_access_key,
            # A private CA's PEM file, or True for the system's CAs.
            verify=ca_bundle or True,
            # SeaweedFS serves buckets path-style (http://host/bucket/key).
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )
        # The same trust for the streaming calls (httpx), built once.
        self._tls: ssl.SSLContext | bool = (
            ssl.create_default_context(cafile=ca_bundle) if ca_bundle else True
        )

    def _presign(self, operation: str, key: str, **params) -> str:
        return self._client.generate_presigned_url(
            operation,
            Params={"Bucket": self.bucket, "Key": key, **params},
            ExpiresIn=_PRESIGN_SECONDS,
        )

    # --- blocking (boto3) ---

    def head_size(self, key: str) -> int | None:
        """Size in bytes of `key`, or None if it isn't there."""
        try:
            response = self._client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            if _not_found(exc):
                return None
            raise
        return int(response["ContentLength"])

    def delete(self, key: str) -> None:
        """Delete `key`. Deleting a key that isn't there is not an error."""
        self._client.delete_object(Bucket=self.bucket, Key=key)

    def create_upload(self, key: str) -> str:
        """Start a multipart upload to `key`; returns its upload id."""
        response = self._client.create_multipart_upload(Bucket=self.bucket, Key=key)
        return response["UploadId"]

    def complete_upload(self, key: str, upload_id: str, expected_parts: int) -> None:
        """Assemble the uploaded parts into `key`. The part list comes from S3
        itself; `expected_parts` guards against a part that went missing.

        Raises UploadNotFound, or StorageError if the part count is off.
        """
        try:
            parts = []
            paginator = self._client.get_paginator("list_parts")
            for page in paginator.paginate(Bucket=self.bucket, Key=key, UploadId=upload_id):
                parts.extend(
                    {"PartNumber": p["PartNumber"], "ETag": p["ETag"]}
                    for p in page.get("Parts", [])
                )
            if len(parts) != expected_parts:
                raise StorageError(
                    f"{len(parts)} parts were received, but the upload has {expected_parts}"
                )
            parts.sort(key=lambda p: p["PartNumber"])
            self._client.complete_multipart_upload(
                Bucket=self.bucket, Key=key, UploadId=upload_id, MultipartUpload={"Parts": parts}
            )
        except ClientError as exc:
            if _not_found(exc):
                raise UploadNotFound(upload_id) from exc
            raise StorageError(str(exc)) from exc

    def abort_upload(self, key: str, upload_id: str) -> None:
        """Abort a multipart upload, dropping its parts. One that's already
        gone is not an error.
        """
        try:
            self._client.abort_multipart_upload(Bucket=self.bucket, Key=key, UploadId=upload_id)
        except ClientError as exc:
            if not _not_found(exc):
                raise

    def put_bytes(self, key: str, data: bytes) -> None:
        """Upload a small object. Only used by fake mode, which stands in for
        the HPC's upload; it creates the bucket if it's missing.
        """
        try:
            self._client.head_bucket(Bucket=self.bucket)
        except ClientError:
            self._client.create_bucket(Bucket=self.bucket)
        self._client.put_object(Bucket=self.bucket, Key=key, Body=data)

    # --- async, streaming (httpx) ---

    async def upload_part(
        self,
        key: str,
        upload_id: str,
        part_number: int,
        body: AsyncIterator[bytes],
        length: int,
    ) -> str:
        """Stream `length` bytes from `body` into part `part_number` of the
        upload. Re-sending a part number replaces it. Returns the part's ETag.

        Raises UploadNotFound, or StorageError if S3 refused the part.
        """
        url = self._presign("upload_part", key, UploadId=upload_id, PartNumber=part_number)
        async with httpx.AsyncClient(timeout=httpx.Timeout(60.0), verify=self._tls) as client:
            try:
                # An explicit Content-Length makes httpx send the stream as is,
                # not chunked; S3 needs the length up front.
                response = await client.put(
                    url, content=body, headers={"Content-Length": str(length)}
                )
            except httpx.HTTPError as exc:
                raise StorageError(f"uploading part {part_number} failed: {exc}") from exc
        if response.status_code == 404:
            raise UploadNotFound(upload_id)
        if response.status_code != 200:
            raise StorageError(
                f"S3 refused part {part_number} ({response.status_code}): {response.text[:500]}"
            )
        return response.headers.get("etag", "")

    async def open_stream(
        self, key: str, *, head: bool = False, range_header: str | None = None,
        if_range: str | None = None,
    ) -> ObjectStream | None:
        """Open `key` for streaming (or just its headers, with `head`).
        `range_header`/`if_range` are the client's, passed through. Returns
        None if the object isn't there; raises StorageError otherwise.
        """
        method, operation = ("HEAD", "head_object") if head else ("GET", "get_object")
        url = self._presign(operation, key)
        headers = {}
        if range_header:
            headers["Range"] = range_header
            if if_range:
                headers["If-Range"] = if_range
        # A slow client pauses the read (backpressure), so the read timeout is
        # generous: it's the longest gap between two chunks.
        client = httpx.AsyncClient(timeout=httpx.Timeout(30.0, read=300.0), verify=self._tls)
        try:
            response = await client.send(client.build_request(method, url, headers=headers),
                                         stream=True)
        except httpx.HTTPError as exc:
            await client.aclose()
            raise StorageError(f"reading {key} failed: {exc}") from exc

        closed = False

        async def aclose() -> None:
            nonlocal closed
            if not closed:
                closed = True
                await response.aclose()
                await client.aclose()

        if response.status_code == 404:
            await aclose()
            return None
        if response.status_code not in (200, 206, 416):
            await aclose()
            raise StorageError(f"reading {key} failed: S3 answered {response.status_code}")

        return ObjectStream(
            status_code=response.status_code,
            headers={h: response.headers[h] for h in _PASSTHROUGH_HEADERS if h in response.headers},
            body=response.aiter_raw(_STREAM_CHUNK_BYTES),
            aclose=aclose,
        )


@lru_cache
def get_storage() -> ResultsStorage:
    return ResultsStorage()
