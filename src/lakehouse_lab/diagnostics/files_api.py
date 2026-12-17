"""Offline Files API v3 experiment. Requests never leave the Python process."""

from collections.abc import Callable
from dataclasses import asdict
from hashlib import sha256
from http import HTTPStatus
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal
from urllib.request import Request
from uuid import UUID, uuid4

from lakehouse_lab.delivery import (
    FileEntry,
    FileIntegrityError,
    PublicationConflictError,
)
from lakehouse_lab.delivery.validation import checked_path, verify_file
from lakehouse_lab.generation import PreparedBatch
from lakehouse_lab.generation.local_storage import LocalBatchPublisher

from .filesystem import _prepare_fixture, _read, _suite, _validate_root
from .managed_publication import _create, _observe
from .probes import Suite

_BASE = "https://files.invalid/api/3.0/fs/files/Volumes/local/metadata/diagnostic/"
type Incomplete = Literal["discard", "retain", "expose"]
type Send = Callable[[Request], HTTPStatus]


def _request(relative: str, data: bytes) -> Request:
    return Request(
        _BASE + relative,
        data=data,
        method="PUT",
        headers={
            "If-None-Match": "*",
            "Content-Length": str(len(data)),
            "Content-Type": "application/octet-stream",
        },
    )


def _receive(
    root: Path,
    request: Request,
    *,
    cut: int | None = None,
    incomplete: Incomplete = "discard",
    observe: Callable[[], None] | None = None,
) -> HTTPStatus:
    """Simulate a conditional PUT with an optional disconnect before the last byte."""
    if (
        request.get_method() != "PUT"
        or not request.full_url.startswith(_BASE)
        or request.get_header("If-none-match") != "*"
        or request.get_header("Content-type") != "application/octet-stream"
        or not isinstance(request.data, bytes)
        or request.get_header("Content-length") != str(len(request.data))
    ):
        raise ValueError("Invalid diagnostic request")
    path = checked_path(root, request.full_url.removeprefix(_BASE))
    created = _store_body(
        path,
        request.data,
        cut=cut,
        incomplete=incomplete,
        observe=(lambda _: observe()) if observe else None,
    )
    return HTTPStatus.OK if created else HTTPStatus.PRECONDITION_FAILED


def _store_body(
    path: Path,
    data: bytes,
    *,
    cut: int | None = None,
    incomplete: Incomplete = "discard",
    observe: Callable[[int], None] | None = None,
) -> bool:
    """Store a validated body exclusively, modeling a disconnect during transfer."""
    if incomplete not in ("discard", "retain", "expose"):
        raise ValueError("Unknown incomplete request policy")
    if path.exists():
        return False

    # The client declares the full length. Only the wire transfer is shortened.
    if cut is not None:
        if not 0 < cut < len(data):
            raise ValueError("Expected a partial transfer")
        received = data[:cut]
        if incomplete == "expose":
            _create(path, received)
        if observe:
            observe(len(received))
        if incomplete == "retain":
            _create(path, received)
        raise ConnectionAbortedError("Incomplete request")
    try:
        _create(path, data)
    except FileExistsError:
        return False
    return True


def _install(
    root: Path, relative: str, data: bytes, expected_sha256: str, send: Send
) -> str:
    """Never retry blindly. Check the exact destination after an ambiguous write."""
    if sha256(data).hexdigest() != expected_sha256:
        raise FileIntegrityError("Source differs from prepared bytes")
    path = checked_path(root, relative)
    try:
        status = send(_request(relative, data))
    except (TimeoutError, ConnectionError):
        if not path.exists():
            raise
        outcome = "reconciled"
    else:
        if status == HTTPStatus.OK:
            outcome = "created"
        elif status == HTTPStatus.PRECONDITION_FAILED:
            outcome = "reused"
        else:
            raise FileIntegrityError("Unexpected conditional upload response")

    path = checked_path(root, relative)
    if not path.is_file() or _read(path) != data:
        if outcome == "created":
            raise FileIntegrityError("Upload acknowledgement differs from storage")
        raise PublicationConflictError("Cannot reconcile diagnostic destination")
    return outcome


def _digest(batch: PreparedBatch) -> str:
    return sha256(batch.manifest.to_bytes()).hexdigest()


def _verify(root: Path, key: UUID, digest: str) -> bool:
    """Use only the final files, batch ID and separately retained manifest digest."""
    manifest, _ = LocalBatchPublisher(root).verify(key, expected_manifest_sha256=digest)
    return manifest.batch_id == str(key)


def _staged_bytes(batch: PreparedBatch, entry: FileEntry) -> bytes:
    relative = f"{entry.entity}/{Path(entry.path).name}"
    return _read(checked_path(batch.batch_directory, relative))


def _parts(root: Path, batch: PreparedBatch, send: Send) -> None:
    for entry in batch.manifest.files:
        _install(root, entry.path, _staged_bytes(batch, entry), entry.sha256, send)
    for entry in batch.manifest.files:
        verify_file(checked_path(root, entry.path), entry, batch.manifest)


def _publish(root: Path, batch: PreparedBatch, send: Send) -> bool:
    key = UUID(batch.manifest.batch_id)
    marker = f"control/{key}.json"
    digest = _digest(batch)
    if not checked_path(root, marker).exists():
        raw = _read(checked_path(batch.batch_directory, "manifest.json"))
        if sha256(raw).hexdigest() != digest:
            raise FileIntegrityError("Changed staging manifest")
        _parts(root, batch, send)
        _install(root, marker, raw, digest, send)
    return _verify(root, key, digest)


def _interruption(
    root: Path, batch: PreparedBatch, case: str, policy: Incomplete, evidence: dict
) -> bool:
    def send(request: Request) -> HTTPStatus:
        return _receive(root, request)

    marker = case != "csv"
    if marker:
        _parts(root, batch, send)
        relative = f"control/{batch.manifest.batch_id}.json"
        data = batch.manifest.to_bytes()
        expected = _digest(batch)
    else:
        entry = batch.manifest.files[0]
        relative = entry.path
        data = _staged_bytes(batch, entry)
        expected = entry.sha256
    path = checked_path(root, relative)
    prefix = data[:-1] if case == "manifest_no_lf" else data[: len(data) // 2]
    evidence.update(declared=len(data), received=len(prefix))

    def observe() -> None:
        evidence["during"] = _observe(root, path, prefix, marker)

    try:
        _receive(
            root,
            _request(relative, data),
            cut=len(prefix),
            incomplete=policy,
            observe=observe,
        )
    except ConnectionAbortedError:
        evidence["after"] = _observe(root, path, prefix, marker)
    else:
        return False
    try:
        evidence["retry"] = _install(root, relative, data, expected, send)
    except PublicationConflictError:
        evidence["retry"] = "blocked"
        evidence["prefix_preserved"] = _read(path) == prefix
        return False
    return (
        evidence["during"]["bytes"] == "absent"
        and evidence["after"]["bytes"] == "absent"
        and evidence["retry"] == "created"
        and _publish(root, batch, send)
    )


def _lost_response(root: Path, batch: PreparedBatch, *, marker: bool) -> bool:
    key = batch.manifest.batch_id
    first = batch.manifest.files[0]
    out = root / ("lost_marker" if marker else "lost_part")
    target = f"control/{key}.json" if marker else first.path
    attempts = 0

    def interrupt(request: Request) -> HTTPStatus:
        nonlocal attempts
        status = _receive(out, request)
        if request.full_url == _BASE + target:
            attempts += 1
            if status == HTTPStatus.OK:
                raise TimeoutError("Simulated lost acknowledgement")
        return status

    return _publish(out, batch, interrupt) and attempts == 1


def _short_body(root: Path, batch: PreparedBatch, observations: dict) -> bool:
    key = UUID(batch.manifest.batch_id)
    # A complete HTTP request with incorrect bytes is a producer error.
    out = root / "short_body"
    _parts(out, batch, lambda req: _receive(out, req))
    relative = f"control/{key}.json"
    shortened = batch.manifest.to_bytes()[:-1]
    status = _receive(out, _request(relative, shortened))
    observation = _observe(out, out / relative, shortened, True)
    observations["short_body"] = dict(
        declared=len(shortened),
        received=len(shortened),
        status=int(status),
        reader=observation["reader"],
    )
    try:
        _verify(out, key, _digest(batch))
    except FileIntegrityError:
        return status == HTTPStatus.OK and _read(out / relative) == shortened
    return False


def _probe(
    suite: Suite,
    root: Path,
    batch: PreparedBatch,
    incomplete: Incomplete,
    observations: dict,
) -> None:
    complete = root / "complete"
    first = batch.manifest.files[0]
    raw = _staged_bytes(batch, first)
    path = checked_path(complete, first.path)

    def send(request: Request) -> HTTPStatus:
        return _receive(complete, request)

    def conflict() -> bool:
        different = b"conflicting data"
        try:
            _install(
                complete,
                first.path,
                different,
                sha256(different).hexdigest(),
                send,
            )
        except PublicationConflictError:
            return _read(path) == raw
        return False

    suite.check(
        "FA-01",
        "create",
        lambda: _install(complete, first.path, raw, first.sha256, send) == "created",
    )
    suite.check(
        "FA-02",
        "duplicate",
        lambda: (
            send(_request(first.path, raw)) == HTTPStatus.PRECONDITION_FAILED
            and _read(path) == raw
        ),
        "FA-01",
    )
    suite.check("FA-03", "conflict", conflict, "FA-02")
    suite.check(
        "FA-04",
        "publish_manifest_last",
        lambda: _publish(complete, batch, send),
        "FA-03",
    )
    suite.check(
        "FA-05", "lost_csv_response", lambda: _lost_response(root, batch, marker=False)
    )
    suite.check(
        "FA-06",
        "lost_manifest_response",
        lambda: _lost_response(root, batch, marker=True),
    )
    for number, case in enumerate(("csv", "manifest", "manifest_no_lf"), 7):
        suite.check(
            f"FA-{number:02}",
            f"interrupt_{case}",
            lambda case=case: _interruption(
                root / case,
                batch,
                case,
                incomplete,
                observations.setdefault(case, {}),
            ),
        )
    suite.check(
        "FA-10",
        "reject_wrong_manifest_digest",
        lambda: _short_body(root, batch, observations),
    )


def run_files_api_experiment(
    *, incomplete: Incomplete = "discard", budget_seconds: float = 60
) -> dict:
    """Compare receiver policies with one synthetic batch and temporary local files."""
    if incomplete not in ("discard", "retain", "expose"):
        raise ValueError("Unknown incomplete request policy")
    suite = _suite(budget_seconds)
    key = uuid4()
    observations = {}
    with TemporaryDirectory() as directory:
        root = Path(directory)
        _validate_root(root, "local", key)
        complete = root / "complete"
        with TemporaryDirectory(dir=root) as staging:
            batch = _prepare_fixture(staging, key)
            digest = _digest(batch)
            _probe(suite, root, batch, incomplete, observations)
        suite.check(
            "FA-11",
            "verify_without_staging",
            lambda: _verify(complete, key, digest),
            "FA-04",
        )
    return dict(
        transport="simulated",
        incomplete=incomplete,
        observations=observations,
        results=[asdict(result) for result in suite.results.values()],
    )
