"""Bounded create-only Files API diagnostic for a single synthetic crop CSV."""

import ssl
from collections.abc import Callable
from contextlib import closing
from hashlib import sha256
from http.client import HTTPResponse, HTTPSConnection
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import UUID, uuid4

from .files_api import _staged_bytes
from .files_api_runtime import bearer_header, regional_host
from .filesystem import _prepare_fixture

_PREFIX = (
    "/api/3.0/fs/files/Volumes/lakehouse_lab_dev/metadata/generator_internal/"
    "files-api-upload-"
)
_SIZE = 138


def _fixture(key: UUID) -> tuple[bytes, bytes, str]:
    with TemporaryDirectory() as staging:
        batch = _prepare_fixture(staging, key)
        entry = batch.manifest.files[0]
        original = _staged_bytes(batch, entry)
    conflict = original.replace(b"CRP001,", b"CRP002,", 1)
    if (
        len(original) != _SIZE
        or sha256(original).hexdigest() != entry.sha256
        or conflict == original
    ):
        raise ValueError("Unexpected synthetic fixture")
    return original, conflict, entry.sha256


def _verify(response: HTTPResponse, digest: str) -> None:
    # A bounded read also detects oversized responses without a Content-Length.
    length = response.getheader("Content-Length")
    if length not in (None, str(_SIZE)):
        raise ValueError("Unexpected size")
    data = response.read(_SIZE + 1)
    if len(data) != _SIZE or sha256(data).hexdigest() != digest:
        raise ValueError("Content differs from the original CSV")


def check_upload(
    *, workspace_id: int, region: str, authorize: Callable[[], str]
) -> dict:
    """Try one create, one duplicate and one conflict. Never retry or delete."""
    host = regional_host(workspace_id, region)
    key = uuid4()
    path = f"{_PREFIX}{key}.csv"
    start = monotonic()
    deadline = start + 60
    statuses: dict[str, int] = {}
    stage = "fixture"
    verified = 0
    authorization = None

    def remaining() -> float:
        nonlocal stage
        seconds = deadline - monotonic()
        if seconds <= 0:
            stage = "budget"
            raise TimeoutError("Diagnostic budget exhausted")
        return min(seconds, 10)

    def exchange(name: str, expected: int, body: bytes | None = None) -> None:
        nonlocal stage, authorization
        stage = "tls"
        with closing(
            HTTPSConnection(host, timeout=remaining(), context=context)
        ) as conn:
            conn.connect()
            if authorization is None:
                remaining()
                stage = "oauth"
                authorization = bearer_header(authorize)

            stage = name
            headers = {"Authorization": authorization}
            if body is not None:
                headers.update(
                    {
                        "If-None-Match": "*",
                        "Content-Length": str(len(body)),
                        "Content-Type": "application/octet-stream",
                    }
                )
            else:
                headers["Cache-Control"] = "no-cache"
            remaining()
            conn.request("GET" if body is None else "PUT", path, body, headers)
            with conn.getresponse() as response:
                code = response.status
                if type(code) is not int or not 100 <= code <= 599:
                    raise ValueError("Invalid HTTP status")
                statuses[name] = code
                if code != expected or response.getheader("Location") is not None:
                    raise ValueError("Unexpected response")
                if body is None:
                    remaining()
                    _verify(response, digest)
                remaining()

    try:
        original, conflict, digest = _fixture(key)
        stage = "tls"
        context = ssl.create_default_context()
        for name, body, expected in (
            ("create", original, 200),
            ("duplicate", original, 412),
            ("conflict", conflict, 412),
        ):
            exchange(name, expected, body)
            exchange(f"verify_{name}", 200)
            verified += 1
    except Exception:
        # SDK errors, response bodies and socket exceptions can contain private data.
        status = "failed"
    else:
        status = "passed"
    return {
        "status": status,
        "stage": stage,
        "experiment_id": str(key),
        "http_statuses": statuses,
        "verified_reads": verified,
        "duration_ms": round((monotonic() - start) * 1000),
    }
