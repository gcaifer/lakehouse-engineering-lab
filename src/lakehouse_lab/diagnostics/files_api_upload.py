"""Bounded create-only Files API diagnostic for a single synthetic crop CSV."""

import json
import ssl
from collections.abc import Callable
from contextlib import closing
from hashlib import sha256
from http.client import HTTPException, HTTPResponse, HTTPSConnection
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import UUID, uuid4

from .files_api import _staged_bytes
from .files_api_runtime import (
    INTERNAL_VOLUME,
    bearer_header,
    regional_host,
    workspace_host,
)
from .filesystem import _prepare_fixture

_VOLUME = f"/Volumes/{INTERNAL_VOLUME.replace('.', '/')}"
_SIZE = 138
_ERROR_LIMIT = 4096
_ERROR_CATEGORIES = {
    "PERMISSION_DENIED": "permission_denied",
    "ACCESS_DENIED": "access_denied",
    "NETWORK_ACCESS_DENIED": "network_access_denied",
    "UNAUTHENTICATED": "unauthenticated",
    "INSUFFICIENT_SCOPE": "insufficient_scope",
    "INVALID_TOKEN": "invalid_token",
    "INVALID_PARAMETER_VALUE": "invalid_parameter",
    "ALREADY_EXISTS": "already_exists",
    "FILE_ALREADY_EXISTS": "already_exists",
    "RESOURCE_ALREADY_EXISTS": "already_exists",
    "NOT_FOUND": "not_found",
    "RESOURCE_DOES_NOT_EXIST": "not_found",
    "REQUEST_LIMIT_EXCEEDED": "rate_limited",
}


def _error_category(response: HTTPResponse) -> str:
    """Map a bounded JSON error to a fixed label. Never echo service text."""
    try:
        media_type = (response.getheader("Content-Type") or "").split(";")[0]
        if media_type.strip().lower() not in (
            "application/json",
            "application/problem+json",
        ):
            return "unclassified"
        length = response.getheader("Content-Length")
        if length is not None and not 0 < int(length) <= _ERROR_LIMIT:
            return "unclassified"
        data = response.read(_ERROR_LIMIT + 1)
        if len(data) > _ERROR_LIMIT or (
            length is not None and len(data) != int(length)
        ):
            return "unclassified"
        payload = json.loads(data.decode("utf-8"))
        if isinstance(payload, dict):
            code = payload.get("error_code", payload.get("error"))
            if isinstance(code, str) and code.isascii():
                return _ERROR_CATEGORIES.get(code.upper(), "unclassified")
    except (OSError, ValueError, RecursionError, HTTPException):
        pass
    return "unclassified"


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
    """Use the v3 regional endpoint with a create-only precondition."""
    return _check_upload(regional_host(workspace_id, region), authorize, v2=False)


def check_upload_v2(*, workspace_url: str, authorize: Callable[[], str]) -> dict:
    """Use the runtime workspace origin and disable overwrite on every v2 PUT."""
    return _check_upload(workspace_host(workspace_url), authorize, v2=True)


def _check_upload(host: str, authorize: Callable[[], str], *, v2: bool) -> dict:
    """Try one create, one duplicate and one conflict. Never retry or delete."""
    key = uuid4()
    if v2:
        path = f"/api/2.0/fs/files{_VOLUME}/files-api-v2-upload-{key}.csv"
        put_path = f"{path}?overwrite=false"
        created, occupied = 204, 409
    else:
        path = f"/api/3.0/fs/files{_VOLUME}/files-api-upload-{key}.csv"
        put_path = path
        created, occupied = 200, 412
    start = monotonic()
    deadline = start + 60
    statuses: dict[str, int] = {}
    error_category = None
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
        nonlocal stage, authorization, error_category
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
                        "Content-Length": str(len(body)),
                        "Content-Type": "application/octet-stream",
                    }
                )
                if not v2:
                    headers["If-None-Match"] = "*"
            else:
                headers["Cache-Control"] = "no-cache"
            remaining()
            if body is None:
                conn.request("GET", path, None, headers)
            else:
                conn.request("PUT", put_path, body, headers)
            with conn.getresponse() as response:
                code = response.status
                if type(code) is not int or not 100 <= code <= 599:
                    raise ValueError("Invalid HTTP status")
                statuses[name] = code
                if response.getheader("Location") is not None:
                    raise ValueError("Unexpected redirect")
                if code != expected:
                    if code >= 400:
                        remaining()
                        error_category = _error_category(response)
                    raise ValueError("Unexpected response")
                # A generic 409 can also mean an unrelated concurrency conflict.
                if v2 and code == 409:
                    remaining()
                    category = _error_category(response)
                    if category != "already_exists":
                        error_category = category
                        raise ValueError("Unconfirmed file conflict")
                if body is None:
                    remaining()
                    _verify(response, digest)
                remaining()

    try:
        original, conflict, digest = _fixture(key)
        stage = "tls"
        context = ssl.create_default_context()
        for name, body, expected in (
            ("create", original, created),
            ("duplicate", original, occupied),
            ("conflict", conflict, occupied),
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
        "api_version": "v2" if v2 else "v3",
        "status": status,
        "stage": stage,
        "experiment_id": str(key),
        "http_statuses": statuses,
        "error_category": error_category,
        "verified_reads": verified,
        "duration_ms": round((monotonic() - start) * 1000),
    }
