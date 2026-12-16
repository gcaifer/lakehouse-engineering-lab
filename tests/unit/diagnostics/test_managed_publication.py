import errno
import json
from pathlib import Path
from uuid import UUID

import pytest

from lakehouse_lab.delivery import FileIntegrityError, PublicationConflictError
from lakehouse_lab.diagnostics import managed_publication as experiment
from lakehouse_lab.diagnostics import probes

KEY = UUID(int=17)


def run(root):
    return experiment.run_publication_experiment(root, experiment_id=KEY)


def verify(root, digest):
    return experiment.verify_publication_experiment(
        root, experiment_id=KEY, report_sha256=digest
    )


def test_retry_only_reuses_identical_content(tmp_path):
    target = tmp_path / "batch.csv"
    assert experiment._install(target, b"first") == "created"
    original = target.stat().st_ino
    assert experiment._install(target, b"first") == "reused"
    with pytest.raises(PublicationConflictError):
        experiment._install(target, b"different")
    assert target.stat().st_ino == original and target.read_bytes() == b"first"


def test_refuse_redirected_paths_and_existing_experiment(tmp_path):
    target = tmp_path / "elsewhere"
    target.mkdir()
    link = tmp_path / "diagnostics"
    link.symlink_to(target, target_is_directory=True)
    with pytest.raises(FileIntegrityError):
        run(tmp_path)
    assert not list(target.iterdir())
    link.unlink()
    report = run(tmp_path)
    with pytest.raises(FileExistsError):
        run(tmp_path)
    assert verify(tmp_path, report["report_sha256"])["status"] == "PASS"


@pytest.mark.parametrize(
    "root", ["/", "relative", "/Volumes/dev/metadata/generator_internal", "/dbfs/tmp"]
)
def test_local_only(root):
    with pytest.raises(ValueError):
        run(Path(root))


def test_unsupported_creation_does_not_leak_paths(tmp_path, monkeypatch):
    original = Path.open

    def refuse(path, mode="r", *args, **kwargs):
        if mode == "xb" and "managed_publication" in path.parts:
            raise OSError(errno.ENOTSUP, "private detail", str(path))
        return original(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", refuse)
    report = run(tmp_path)
    assert str(tmp_path) not in json.dumps(report)
    assert "private detail" not in json.dumps(report)
    first, *rest = report["results"]
    assert first["status"] == "UNSUPPORTED"
    assert all(row["status"] == "SKIPPED" for row in rest)
    assert verify(tmp_path, report["report_sha256"])["status"] == "FAIL"


def test_expired_budget_skips_delivery_writes(tmp_path, monkeypatch):
    expired = probes.perf_counter() + 3600
    monkeypatch.setattr(probes, "perf_counter", lambda: expired)
    report = run(tmp_path)
    assert all(row["reason"] == "budget" for row in report["results"])
    assert not list(tmp_path.rglob("*.csv"))


def test_missing_or_untrusted_report_is_read_only(tmp_path):
    with pytest.raises(ValueError):
        verify(tmp_path, "invalid")
    assert verify(tmp_path, "0" * 64)["status"] == "FAIL"
    assert not list(tmp_path.iterdir())
    run(tmp_path)
    assert verify(tmp_path, "0" * 64)["status"] == "FAIL"


@pytest.mark.parametrize("damage", ["report", "marker", "csv", "symlink"])
def test_tampering_rejected_without_repairs(tmp_path, damage):
    report = run(tmp_path)
    folder = experiment._directory(tmp_path, KEY)
    marker = folder / "complete" / "control" / f"{KEY}.json"
    if damage == "report":
        path = folder / "report.json"
    elif damage == "csv":
        path = next((folder / "complete").rglob("*.csv"))
    else:
        path = marker
    original = path.read_bytes()
    if damage == "symlink":
        moved = path.rename(tmp_path / "moved")
        path.symlink_to(moved)
    else:
        path.write_bytes(original + b" ")
    assert verify(tmp_path, report["report_sha256"])["status"] == "FAIL"
    if damage == "symlink":
        assert path.is_symlink() and path.read_bytes() == original
    else:
        assert path.read_bytes() == original + b" "


def test_part_verification_failure_withholds_marker(tmp_path, monkeypatch):
    original = experiment.verify_file

    def fail_part(path, *args):
        if "complete" in path.parts:
            raise FileIntegrityError("private failure")
        original(path, *args)

    monkeypatch.setattr(experiment, "verify_file", fail_part)
    report = run(tmp_path)
    rows = {row["test_id"]: row for row in report["results"]}
    assert rows["PUB-08"]["status"] == "FAIL"
    assert rows["PUB-11"]["reason"] == "PUB-08"
    assert rows["PUB-09"]["status"] == "PASS"
    assert "private failure" not in json.dumps(report)
    assert not (experiment._directory(tmp_path, KEY) / "complete" / "control").exists()


def test_failed_report_write_stops_run(tmp_path, monkeypatch):
    monkeypatch.setattr(experiment, "_write", lambda path, data: False)
    with pytest.raises(FileIntegrityError, match="diagnostic report"):
        run(tmp_path)


@pytest.mark.parametrize(
    "root",
    [
        "/tmp/dev",
        "/Volumes/dev/landing/generator_internal",
        "/Volumes/dev/metadata/other",
        "/Volumes/dev/metadata/generator_internal/source_state",
        "/Volumes/dev/metadata/../generator_internal",
    ],
)
def test_volume_mode_rejects_unapproved_roots(root):
    with pytest.raises(ValueError, match="Expected"):
        experiment.run_publication_experiment(
            Path(root), storage="unity_catalog_volume"
        )
    with pytest.raises(ValueError, match="Expected"):
        experiment.verify_publication_experiment(
            Path(root),
            storage="unity_catalog_volume",
            experiment_id=KEY,
            report_sha256="a" * 64,
        )


def test_report_bound_to_storage_and_package(tmp_path, monkeypatch):
    report = run(tmp_path)
    digest = report["report_sha256"]
    with monkeypatch.context() as patch:
        patch.setattr(experiment, "_validate_root", lambda *_: None)
        check = experiment.verify_publication_experiment(
            tmp_path,
            storage="unity_catalog_volume",
            experiment_id=KEY,
            report_sha256=digest,
        )
        assert check["status"] == "FAIL"
    monkeypatch.setattr(experiment, "__version__", "other")
    assert verify(tmp_path, digest)["status"] == "FAIL"
