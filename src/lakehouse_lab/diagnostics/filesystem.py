"""Compare temporary and persistent storage in fresh, isolated experiment trees."""

import csv
import json
import os
import platform
import re
import sys
from contextlib import ExitStack
from dataclasses import asdict
from datetime import UTC, datetime
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import perf_counter
from typing import Literal
from uuid import UUID, uuid4

from lakehouse_lab import __version__
from lakehouse_lab.delivery import (
    FileIntegrityError,
    PublicationConflictError,
    verify_batch,
)
from lakehouse_lab.delivery.validation import calculate_sha256, checked_path
from lakehouse_lab.generation import (
    GenerationConfig,
    PreparedBatch,
    generate_dataset,
    prepare_batch,
    publish_batch,
    serialize_dataset,
    to_source_records,
)
from lakehouse_lab.generation.publication import _install

from .probes import Result, Suite, require_existing, sync_directory

type Storage = Literal["local", "unity_catalog_volume"]
_LIMIT = 64 * 1024
_TEXT = "trial_id,plot_id\nTRL0001,PLT000001\n"
_BYTES = bytes(range(256))
_FIXTURE = b"lakehouse-lab persistence fixture v1\n"
_STATE = (
    b'{"revision":2,"next_trial_id":13,"next_plot_id":1801,"next_observation_id":7201}'
)
_BASE = "diagnostics/filesystem_compatibility"


def _write(path: Path, data: bytes) -> bool:
    if len(data) > _LIMIT:
        raise ValueError("Diagnostic payload exceeds limit")
    # Only in a fresh single-writer tree. Test exclusive mode separately.
    if path.is_symlink() or path.exists():
        raise FileExistsError
    with path.open("wb") as stream:
        return stream.write(data) == len(data)


def _read(path: Path) -> bytes:
    with path.open("rb") as stream:
        payload = stream.read(_LIMIT + 1)
    if len(payload) > _LIMIT:
        raise FileIntegrityError("Evidence exceeds limit")
    return payload


def _validate_root(root: Path, storage: Storage, key: UUID) -> None:
    if not isinstance(key, UUID) or not root.is_absolute() or ".." in root.parts:
        raise ValueError("Expected an absolute root and experiment UUID")
    if storage == "unity_catalog_volume":
        if not re.fullmatch(
            r"/Volumes/[A-Za-z0-9_-]+/metadata/generator_internal", str(root)
        ):
            raise ValueError("Expected the internal diagnostic volume")
    elif (
        storage != "local"
        or root.parts[1:2] in (("Volumes",), ("dbfs",))
        or len(root.parts) < 2
    ):
        raise ValueError("Expected isolated local storage")
    if not root.is_dir() or any(p.is_symlink() for p in (root, *root.parents)):
        raise ValueError("Missing or redirected diagnostic root")


def _directory(root: Path, storage: Storage, key: UUID) -> Path:
    _validate_root(root, storage, key)
    return checked_path(root, f"{_BASE}/{key}")


def _runtime(s: Suite, expected: str) -> None:
    s.check("RT-01", "python_312", lambda: sys.version_info[:2] == (3, 12))
    s.check(
        "RT-02",
        "standard_library",
        lambda: all(import_module(n) for n in ("csv", "hashlib", "tempfile", "json")),
    )
    s.check(
        "RT-03",
        "package_import",
        lambda: callable(import_module("lakehouse_lab.generation").generate_dataset),
    )
    s.check("RT-04", "package_version", lambda: __version__ == expected)

    def temporary() -> bool:
        with TemporaryDirectory() as tmp:
            return _write(Path(tmp) / "sample", _BYTES)

    s.check("RT-05", "temporary_storage", temporary)
    s.check(
        "RT-06",
        "os_features",
        lambda: all(
            hasattr(os, k) for k in ("link", "replace", "fsync", "O_DIRECTORY")
        ),
    )


def _basic(s: Suite, root: Path) -> None:
    folder = root / "sequential"
    text = folder / "sample.csv"
    binary = folder / "sample.bin"

    def mkdir(path: Path) -> bool:
        path.mkdir(parents=True)
        return path.is_dir()

    def csv_roundtrip() -> bool:
        with text.open(encoding="utf-8", newline="") as stream:
            return list(csv.reader(stream)) == [
                ["trial_id", "plot_id"],
                ["TRL0001", "PLT000001"],
            ]

    def utf8() -> bool:
        path = folder / "unicode.txt"
        sample = "Estação experimental 🌱"
        return (
            _write(path, sample.encode()) and path.read_text(encoding="utf-8") == sample
        )

    s.check("FS-01", "mkdir", lambda: mkdir(folder))
    s.check("FS-02", "nested_mkdir", lambda: mkdir(folder / "a" / "b"), "FS-01")
    s.check(
        "FS-03",
        "text_write",
        lambda: (
            text.write_text(_TEXT, encoding="utf-8") == len(_TEXT)
            and _read(text) == _TEXT.encode()
        ),
        "FS-01",
    )
    s.check(
        "FS-04",
        "binary_write",
        lambda: _write(binary, _BYTES) and _read(binary) == _BYTES,
        "FS-01",
    )
    s.check("FS-05", "utf8", utf8, "FS-01")
    s.check("FS-06", "csv_read", csv_roundtrip, "FS-03")
    s.check(
        "FS-07",
        "list_files",
        lambda: {text, binary} <= set(folder.iterdir()),
        "FS-03",
        "FS-04",
    )
    s.check("FS-08", "file_size", lambda: binary.stat().st_size == len(_BYTES), "FS-04")
    s.check(
        "FS-09",
        "sha256",
        lambda: calculate_sha256(binary) == sha256(_BYTES).hexdigest(),
        "FS-04",
    )
    s.check("FS-10", "read_after_close", lambda: _read(text) == _TEXT.encode(), "FS-03")


def _exclusive(s: Suite, root: Path) -> None:
    folder = root / "exclusive_create"
    path = folder / "sample"

    def exclusive_write(value: str) -> bool:
        with path.open("x", encoding="utf-8") as stream:
            return stream.write(value) == len(value)

    def create() -> bool:
        folder.mkdir()
        return exclusive_write(_TEXT)

    s.check("EX-01", "exclusive_create", create)
    s.check(
        "EX-02",
        "reject_duplicate",
        lambda: require_existing(lambda: exclusive_write("replacement")),
        "EX-01",
    )
    s.check(
        "EX-03", "original_preserved", lambda: _read(path) == _TEXT.encode(), "EX-01"
    )
    s.check(
        "EX-04",
        "reject_existing_directory",
        lambda: require_existing(folder.mkdir),
        "EX-01",
    )
    s.check(
        "EX-05",
        "reopen_digest",
        lambda: calculate_sha256(path) == sha256(_TEXT.encode()).hexdigest(),
        "EX-01",
    )


def _links(s: Suite, root: Path) -> None:
    folder = root / "hard_links"
    src = folder / "temporary"
    dst = folder / "final"

    def link() -> bool:
        folder.mkdir()
        _write(src, _BYTES)
        os.link(src, dst)
        return dst.is_file()

    def unlink() -> bool:
        src.unlink()
        return _read(dst) == _BYTES

    def collision() -> bool:
        other = folder / "other"
        _write(other, b"different")
        return require_existing(lambda: os.link(other, dst)) and _read(dst) == _BYTES

    def across() -> bool:
        target = folder / "control" / "marker"
        target.parent.mkdir()
        os.link(dst, target)
        return _read(target) == _BYTES

    s.check("HL-01", "hard_link", link)
    s.check(
        "HL-02", "linked_bytes", lambda: _read(src) == _read(dst) == _BYTES, "HL-01"
    )
    s.check("HL-03", "unlink_temporary", unlink, "HL-02")
    s.check("HL-04", "reject_link_collision", collision, "HL-01")
    s.check("HL-05", "cross_directory_link", across, "HL-01")


def _state(s: Suite, root: Path) -> None:
    folder = root / "state"
    dst = folder / "state.json"

    def setup() -> bool:
        folder.mkdir()
        return _write(dst, b'{"revision":1}')

    def buffered(sync: bool) -> bool:
        with NamedTemporaryFile(dir=folder, delete_on_close=False) as tmp:
            tmp.write(_STATE)
            tmp.flush()
            if sync:
                os.fsync(tmp.fileno())
            tmp.close()
            return _read(Path(tmp.name)) == _STATE

    def replace(value: bytes) -> bool:
        with NamedTemporaryFile(dir=folder, delete=False) as tmp:
            tmp.write(value)
        os.replace(tmp.name, dst)
        return _read(dst) == value and not Path(tmp.name).exists()

    def open_dir() -> bool:
        os.close(os.open(folder, os.O_DIRECTORY))
        return True

    s.check("ST-01", "initial_state", setup)
    s.check("ST-02", "buffer_flush", lambda: buffered(False), "ST-01")
    s.check("ST-03", "file_fsync", lambda: buffered(True), "ST-02")
    s.check("ST-04", "replace_existing", lambda: replace(_STATE), "ST-01")
    s.check(
        "ST-05",
        "read_revision",
        lambda: json.loads(_read(dst)) == json.loads(_STATE),
        "ST-04",
    )
    s.check("ST-06", "open_directory", open_dir, "ST-01")
    s.check("ST-07", "directory_fsync", lambda: sync_directory(folder), "ST-06")
    s.check("ST-08", "repeat_replace", lambda: replace(b'{"revision":3}'), "ST-05")


def _fixture_config(key: UUID) -> GenerationConfig:
    return GenerationConfig(
        trials=1,
        genotypes_per_trial=1,
        replications=1,
        crops=1,
        locations=1,
        seasons=1,
        genotypes_per_crop=1,
        source_system="diagnostic",
        batch_id=key,
        generated_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


def _prepare_fixture(tmp: str, key: UUID) -> PreparedBatch:
    config = _fixture_config(key)
    staged = serialize_dataset(to_source_records(generate_dataset(config)), tmp)
    return prepare_batch(staged)


def _publication(s: Suite, root: Path, key: UUID) -> str | None:
    """Seed a partial installation with the real publisher's install primitive."""
    out = root / "publication"
    control = out / "control" / f"{key}.json"
    with ExitStack() as stack:
        prepared: PreparedBatch

        def first() -> bool:
            nonlocal prepared
            tmp = stack.enter_context(TemporaryDirectory())
            prepared = _prepare_fixture(tmp, key)
            entry = prepared.manifest.files[0]
            part = prepared.batch_directory / entry.entity / Path(entry.path).name
            _install(out / entry.path, part, entry.sha256)
            return calculate_sha256(out / entry.path) == entry.sha256

        def resume() -> bool:
            result = publish_batch(prepared.batch_directory, out)
            return result.status == "resumed" and result.files_reused == 1

        def conflict() -> bool:
            other = out / "conflict"
            path = other / prepared.manifest.files[0].path
            path.parent.mkdir(parents=True)
            _write(path, b"different")
            try:
                publish_batch(prepared.batch_directory, other)
            except PublicationConflictError:
                return (
                    _read(path) == b"different"
                    and not (other / "control" / control.name).exists()
                )
            return False

        def complete() -> bool:
            return _read(control) == prepared.manifest.to_bytes() and all(
                calculate_sha256(out / f.path) == f.sha256
                for f in prepared.manifest.files
            )

        s.check("PB-01", "install_first_part", first, "HL-03", "HL-04", "RT-05")
        s.check(
            "PB-02", "partial_without_marker", lambda: not control.exists(), "PB-01"
        )
        s.check("PB-03", "resume_partial", resume, "PB-02", "HL-05")
        s.check("PB-04", "reject_conflicting_bytes", conflict, "PB-01")
        s.check("PB-05", "marker_with_complete_parts", complete, "PB-03")
        if s.check(
            "PB-06",
            "verify_publication",
            lambda: verify_batch(control, out) == prepared.manifest,
            "PB-05",
        ):
            return sha256(prepared.manifest.to_bytes()).hexdigest()
    return None


def _suite(budget_seconds: float) -> Suite:
    if not 0 < budget_seconds <= 300:
        raise ValueError("Expected a probe budget of at most 300 seconds")
    return Suite(perf_counter() + budget_seconds)


def run_experiment(
    root: Path,
    *,
    storage: Storage,
    expected_version: str,
    experiment_id: UUID | None = None,
    budget_seconds: float = 180,
) -> dict:
    """Run a bounded experiment. Retain the returned report digest independently."""
    s = _suite(budget_seconds)
    key = uuid4() if experiment_id is None else experiment_id
    folder = _directory(root, storage, key)
    _runtime(s, expected_version)
    if not all(s.passed(k) for k in ("RT-01", "RT-02", "RT-03", "RT-04")):
        raise RuntimeError("Incompatible diagnostic runtime or expired budget")
    if folder.exists():
        raise FileExistsError("Experiment already exists")
    folder.mkdir(parents=True, exist_ok=False)
    fixture = folder / "persistence" / "fixture.bin"
    fixture.parent.mkdir()
    if not _write(fixture, _FIXTURE) or _read(fixture) != _FIXTURE:
        raise FileIntegrityError("Cannot preserve persistence evidence")
    _basic(s, folder)
    _exclusive(s, folder)
    _links(s, folder)
    _state(s, folder)
    digest = _publication(s, folder, key)
    report = dict(
        experiment_id=str(key),
        storage_type=storage,
        python_version=platform.python_version(),
        package_version=__version__,
        timestamp=datetime.now(UTC).isoformat(),
        fixture_sha256=sha256(_FIXTURE).hexdigest(),
        manifest_sha256=digest,
        results=[asdict(item) for item in s.results.values()],
    )
    raw = json.dumps(report, sort_keys=True, allow_nan=False).encode()
    path = folder / "report.json"
    if not _write(path, raw) or _read(path) != raw:
        raise FileIntegrityError("Cannot verify diagnostic report")
    return dict(**report, report_sha256=sha256(raw).hexdigest())


def verify_persistence(
    root: Path,
    *,
    storage: Storage,
    experiment_id: UUID,
    report_sha256: str,
    budget_seconds: float = 60,
) -> list[dict]:
    """Read only, using the report digest retained by the first execution."""
    s = _suite(budget_seconds)
    folder = _directory(root, storage, experiment_id)
    if not re.fullmatch("[a-f0-9]{64}", report_sha256):
        raise ValueError("Invalid report digest")
    s.check("PS-01", "experiment_directory", folder.is_dir)
    fixture = checked_path(folder, "persistence/fixture.bin")

    def evidence() -> bool:
        nonlocal report
        raw = _read(checked_path(folder, "report.json"))
        if sha256(raw).hexdigest() != report_sha256:
            return False
        report = json.loads(raw)
        return (
            report["experiment_id"] == str(experiment_id)
            and report["storage_type"] == storage
            and calculate_sha256(fixture)
            == report["fixture_sha256"]
            == sha256(_FIXTURE).hexdigest()
        )

    report = {}
    s.check("PS-02", "fixture_read", lambda: _read(fixture) == _FIXTURE, "PS-01")
    if s.check("PS-03", "verify_evidence", evidence, "PS-02"):
        for item in report["results"]:
            if item["test_id"] in ("ST-05", "ST-08", "PB-06"):
                s.results[item["test_id"]] = Result(**item)

    def revision() -> bool:
        expected = b'{"revision":3}' if s.passed("ST-08") else _STATE
        return _read(checked_path(folder, "state/state.json")) == expected

    def publication() -> bool:
        out = checked_path(folder, "publication")
        path = checked_path(out, f"control/{experiment_id}.json")
        return sha256(_read(path)).hexdigest() == report[
            "manifest_sha256"
        ] and verify_batch(path, out).batch_id == str(experiment_id)

    s.check("PS-04", "persistent_revision", revision, "PS-03", "ST-05")
    s.check("PS-05", "persistent_publication", publication, "PS-03", "PB-06")
    return [asdict(item) for key, item in s.results.items() if key.startswith("PS-")]
