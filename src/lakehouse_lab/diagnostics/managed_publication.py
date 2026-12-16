"""Probe exclusive creation at final names on local or internal volume storage."""

import json
import platform
import re
from dataclasses import asdict
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from lakehouse_lab import __version__
from lakehouse_lab.delivery import (
    DeliveryError,
    FileIntegrityError,
    PublicationConflictError,
    verify_batch,
)
from lakehouse_lab.delivery.validation import checked_path, verify_file
from lakehouse_lab.generation import PreparedBatch

from .filesystem import Storage, _prepare_fixture, _read, _suite, _validate_root, _write
from .probes import Suite, require_existing


def _directory(root: Path, key: UUID, storage: Storage = "local") -> Path:
    _validate_root(root, storage, key)
    return checked_path(root, f"diagnostics/managed_publication/{key}")


def _create(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        if stream.write(data) != len(data):
            raise FileIntegrityError("Short exclusive write")


def _install(path: Path, data: bytes) -> str:
    """Reconcile a lost response by comparing exact bytes, never by overwriting."""
    try:
        _create(path, data)
    except FileExistsError:
        if path.is_symlink() or not path.is_file() or _read(path) != data:
            raise PublicationConflictError(
                "Conflicting diagnostic destination"
            ) from None
        return "reused"
    if _read(path) != data:
        raise FileIntegrityError("Exclusive write differs from source")
    return "created"


def _parts(root: Path, prepared: PreparedBatch) -> None:
    for entry in prepared.manifest.files:
        staged = prepared.batch_directory / entry.entity / Path(entry.path).name
        path = checked_path(root, entry.path)
        _install(path, _read(staged))
        verify_file(path, entry, prepared.manifest)


def _observe(root: Path, path: Path, prefix: bytes, marker: bool) -> dict:
    """Open a second handle. Missing, empty and readable are distinct observations."""
    try:
        raw = _read(path)
    except FileNotFoundError:
        return {"bytes": "absent"}
    result = {"bytes": "prefix" if raw == prefix else "other"}
    if not raw:
        result["bytes"] = "empty"
    if marker:
        try:
            verify_batch(path, root)
        except DeliveryError:
            result["reader"] = "rejected"
        else:
            result["reader"] = "accepted"
    return result


def _interrupt(
    root: Path, prepared: PreparedBatch, *, marker: bool, omit_lf: bool = False
) -> dict:
    """Simulate an interrupted transfer by closing after a flushed prefix."""
    manifest = prepared.manifest
    if marker:
        _parts(root, prepared)
        path = checked_path(root, f"control/{manifest.batch_id}.json")
        data = manifest.to_bytes()
    else:
        entry = manifest.files[0]
        path = checked_path(root, entry.path)
        data = _read(prepared.batch_directory / entry.entity / Path(entry.path).name)
    prefix = data[:-1] if omit_lf else data[: len(data) // 2]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        if stream.write(prefix) != len(prefix):
            raise FileIntegrityError("Short prefix write")
        stream.flush()
        during = _observe(root, path, prefix, marker)
    after = _observe(root, path, prefix, marker)
    try:
        retry = _install(path, data)
    except PublicationConflictError:
        retry = "blocked"
    if retry == "created" and after["bytes"] != "absent":
        raise FileIntegrityError("Exclusive retry replaced a visible destination")
    if retry == "blocked" and after["bytes"] == "prefix" and _read(path) != prefix:
        raise FileIntegrityError("Retry changed incomplete bytes")
    return {"during": during, "after": after, "retry": retry}


def _check_interruption(
    suite: Suite, root: Path, prepared: PreparedBatch, key: str, visibility: str
) -> dict:
    name = root.name
    marker = name != "csv"
    observation = {}

    def simulate() -> bool:
        observation.update(
            _interrupt(root, prepared, marker=marker, omit_lf=name == "manifest_no_lf")
        )
        return all(
            observation[phase]["bytes"] != "other" for phase in ("during", "after")
        )

    suite.check(key, f"{name}_interruption", simulate, "PUB-03")
    suite.check(
        visibility,
        f"{name}_hidden_while_open",
        lambda: observation["during"]["bytes"] == "absent",
        key,
    )
    if marker:
        suite.check(
            key + "-V",
            f"{name}_reader_rejects_prefix",
            lambda: all(
                observation[phase].get("reader") != "accepted"
                for phase in ("during", "after")
            ),
            key,
        )
    suite.check(
        key + "-R",
        f"{name}_retry_completes",
        lambda: observation["retry"] in ("created", "reused"),
        key,
    )
    return observation


def _publication(suite: Suite, folder: Path, prepared: PreparedBatch) -> dict:
    root = folder / "complete"
    manifest = prepared.manifest
    control = checked_path(root, f"control/{manifest.batch_id}.json")
    first = manifest.files[0]
    path = checked_path(root, first.path)
    data = _read(prepared.batch_directory / first.entity / Path(first.path).name)
    expected = manifest.to_bytes()

    def conflict() -> bool:
        try:
            _install(path, b"conflict")
        except PublicationConflictError:
            return _read(path) == data
        return False

    def lost_response() -> bool:
        entry = manifest.files[1]
        target = checked_path(root, entry.path)
        raw = _read(prepared.batch_directory / entry.entity / Path(entry.path).name)
        _create(target, raw)
        return _install(target, raw) == "reused"

    def complete() -> bool:
        _parts(root, prepared)
        return (
            not control.exists()
            and _install(control, expected) == "created"
            and verify_batch(control, root) == manifest
        )

    def replay() -> bool:
        return (
            _install(control, expected) == "reused"
            and verify_batch(control, root) == manifest
        )

    suite.check("PUB-01", "create_part", lambda: _install(path, data) == "created")
    suite.check(
        "PUB-02",
        "duplicate_refused",
        lambda: require_existing(lambda: _create(path, data)) and _read(path) == data,
        "PUB-01",
    )
    suite.check("PUB-03", "conflict_preserved", conflict, "PUB-02")
    suite.check(
        "PUB-06", "reuse_part", lambda: _install(path, data) == "reused", "PUB-03"
    )
    suite.check("PUB-07", "lost_part_response", lost_response, "PUB-06")
    suite.check("PUB-08", "manifest_last", complete, "PUB-07")
    suite.check("PUB-11", "replay_delivery", replay, "PUB-08")
    return {
        name: _check_interruption(suite, folder / name, prepared, key, visibility)
        for name, key, visibility in (
            ("csv", "PUB-04", "PUB-05"),
            ("manifest", "PUB-09", "PUB-10"),
            ("manifest_no_lf", "PUB-09B", "PUB-10B"),
        )
    }


def run_publication_experiment(
    root: Path,
    *,
    storage: Storage = "local",
    experiment_id: UUID | None = None,
    budget_seconds: float = 60,
) -> dict:
    """Probe a fresh diagnostic tree. Retain the returned report digest separately."""
    suite = _suite(budget_seconds)
    key = uuid4() if experiment_id is None else experiment_id
    folder = _directory(root, key, storage)
    if folder.exists():
        raise FileExistsError("Experiment already exists")
    with TemporaryDirectory() as staging:
        prepared = _prepare_fixture(staging, key)
        folder.mkdir(parents=True, exist_ok=False)
        observations = _publication(suite, folder, prepared)
    report = dict(
        experiment_id=str(key),
        storage_type=storage,
        python_version=platform.python_version(),
        package_version=__version__,
        timestamp=datetime.now(UTC).isoformat(),
        manifest_sha256=sha256(prepared.manifest.to_bytes()).hexdigest(),
        observations=observations,
        results=[asdict(item) for item in suite.results.values()],
    )
    raw = json.dumps(report, sort_keys=True, allow_nan=False).encode()
    path = folder / "report.json"
    if not _write(path, raw) or _read(path) != raw:
        raise FileIntegrityError("Cannot verify diagnostic report")
    return dict(**report, report_sha256=sha256(raw).hexdigest())


def verify_publication_experiment(
    root: Path, *, experiment_id: UUID, report_sha256: str, storage: Storage = "local"
) -> dict:
    """Read only the successful delivery using a separately retained report digest."""
    if not re.fullmatch("[a-f0-9]{64}", report_sha256):
        raise ValueError("Invalid report digest")
    folder = _directory(root, experiment_id, storage)

    def verify() -> bool:
        raw = _read(checked_path(folder, "report.json"))
        if sha256(raw).hexdigest() != report_sha256:
            return False
        report = json.loads(raw)
        if (
            report["experiment_id"] != str(experiment_id)
            or report["storage_type"] != storage
            or report["package_version"] != __version__
        ):
            return False
        out = checked_path(folder, "complete")
        path = checked_path(out, f"control/{experiment_id}.json")
        if sha256(_read(path)).hexdigest() != report["manifest_sha256"]:
            return False
        return verify_batch(path, out).batch_id == str(experiment_id)

    suite = _suite(60)
    suite.check("PUB-12", "independent_delivery", verify)
    return asdict(suite.results["PUB-12"])
