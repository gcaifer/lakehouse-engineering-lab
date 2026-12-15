import errno
import json
import os
from hashlib import sha256
from pathlib import Path
from time import perf_counter
from uuid import UUID, uuid4

import pytest

from lakehouse_lab import __version__
from lakehouse_lab.delivery import FileIntegrityError
from lakehouse_lab.diagnostics import filesystem, run_experiment, verify_persistence
from lakehouse_lab.diagnostics.probes import Suite


def run(root, **kwargs):
    return run_experiment(root, storage="local", expected_version=__version__, **kwargs)


def verify(root, report):
    return verify_persistence(
        root,
        storage="local",
        experiment_id=UUID(report["experiment_id"]),
        report_sha256=report["report_sha256"],
    )


def statuses(rows):
    return {r["test_id"]: r["status"] for r in rows}


@pytest.mark.parametrize(
    "exception, expected",
    [
        (OSError(errno.ENOTSUP, "private"), "UNSUPPORTED"),
        (NotImplementedError("private"), "UNSUPPORTED"),
        (PermissionError("private"), "DENIED"),
        (FileNotFoundError("private"), "FAIL"),
        (OSError(errno.EXDEV, "private"), "INCONCLUSIVE"),
        (OSError(errno.EINVAL, "private"), "INCONCLUSIVE"),
        (RuntimeError("private"), "ERROR"),
    ],
)
def test_classification_and_prerequisites(exception, expected):
    def fail():
        raise exception

    suite = Suite(perf_counter() + 5)
    assert not suite.check("a", "operation", fail)
    assert suite.results["a"].status == expected
    assert "private" not in str(suite.results)
    assert not suite.check("b", "dependent", lambda: pytest.fail("ran"), "a")
    assert suite.results["b"].reason == "a"
    assert suite.check("c", "other", lambda: True)
    with pytest.raises(ValueError):
        suite.check("a", "duplicate", lambda: True)


def test_expired_budget_skips_io():
    suite = Suite(perf_counter() - 1)
    assert not suite.check("a", "operation", lambda: pytest.fail("ran"))
    assert suite.results["a"].reason == "budget"


@pytest.mark.parametrize("budget", [0, -1, 301, float("nan")])
def test_invalid_budget(tmp_path, budget):
    with pytest.raises(ValueError):
        run(tmp_path, budget_seconds=budget)
    assert not list(tmp_path.iterdir())


def test_version_mismatch_before_writes(tmp_path):
    with pytest.raises(RuntimeError):
        run_experiment(tmp_path, storage="local", expected_version="wrong")
    assert not list(tmp_path.iterdir())


def test_experiment_isolation(tmp_path):
    original = tmp_path / "source_state" / "state.json"
    original.parent.mkdir()
    original.write_bytes(b"untouched")
    key = uuid4()
    first = run(tmp_path, experiment_id=key)
    with pytest.raises(FileExistsError):
        run(tmp_path, experiment_id=key)
    assert run(tmp_path)["experiment_id"] != str(key)
    assert original.read_bytes() == b"untouched"
    assert len(list(tmp_path.rglob("report.json"))) == 2
    assert str(tmp_path) not in json.dumps(first)


@pytest.mark.parametrize(
    "path,storage",
    [
        ("relative", "local"),
        ("/tmp/../other", "local"),
        ("/", "local"),
        ("/Volumes/dev/metadata/generator_internal", "local"),
        ("/Volumes/dev/landing/field_trials", "unity_catalog_volume"),
        (
            "/Volumes/dev/metadata/generator_internal/source_state",
            "unity_catalog_volume",
        ),
        ("/tmp", "unity_catalog_volume"),
    ],
)
def test_refuse_unapproved_paths(path, storage):
    with pytest.raises(ValueError):
        filesystem._directory(Path(path), storage, uuid4())


def test_reject_redirected_directory(tmp_path):
    target = tmp_path / "elsewhere"
    target.mkdir()
    (tmp_path / "diagnostics").symlink_to(target, target_is_directory=True)
    with pytest.raises(FileIntegrityError):
        run(tmp_path)
    assert not list(target.iterdir())


def test_payload_bounds(tmp_path):
    with pytest.raises(ValueError):
        filesystem._write(tmp_path / "large", b"x" * 65537)
    assert not list(tmp_path.iterdir())
    assert filesystem._write(tmp_path / "sample", b"x")
    with pytest.raises(FileExistsError):
        filesystem._write(tmp_path / "sample", b"y")
    assert (tmp_path / "sample").read_bytes() == b"x"


@pytest.mark.parametrize(
    "method,key,dependent",
    [
        ("link", "HL-01", "PB-01"),
        ("replace", "ST-04", "ST-05"),
        ("fsync", "ST-03", "ST-07"),
    ],
)
def test_unsupported_primitive(tmp_path, monkeypatch, method, key, dependent):
    def unavailable(*args, **kwargs):
        raise OSError(errno.ENOTSUP, "private details")

    monkeypatch.setattr(os, method, unavailable)
    report = run(tmp_path)
    result = statuses(report["results"])
    assert result[key] == "UNSUPPORTED"
    assert result[dependent] == ("UNSUPPORTED" if method == "fsync" else "SKIPPED")
    assert "private details" not in json.dumps(report)
    checked = statuses(verify(tmp_path, report))
    assert checked["PS-03"] == "PASS"
    assert checked["PS-04"] == ("SKIPPED" if method == "replace" else "PASS")
    assert checked["PS-05"] == ("SKIPPED" if method == "link" else "PASS")


def test_unsupported_exclusive_mode_still_captures_report(tmp_path, monkeypatch):
    original = Path.open

    def unavailable(path, mode="r", *args, **kwargs):
        if mode == "x" and "exclusive_create" in path.parts:
            raise OSError(errno.ENOSYS, "unavailable")
        return original(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", unavailable)
    report = run(tmp_path)
    result = statuses(report["results"])
    assert result["EX-01"] == "UNSUPPORTED" and result["EX-02"] == "SKIPPED"
    assert result["FS-09"] == "PASS"


def test_report_is_anchored_outside_storage(tmp_path):
    report = run(tmp_path)
    path = next(tmp_path.rglob("report.json"))
    assert sha256(path.read_bytes()).hexdigest() == report["report_sha256"]
    path.write_bytes(path.read_bytes() + b" ")
    checked = statuses(verify(tmp_path, report))
    assert checked["PS-03"] == "FAIL"
    assert checked["PS-04"] == checked["PS-05"] == "SKIPPED"


@pytest.mark.parametrize(
    "filename,key",
    [("fixture.bin", "PS-02"), ("state.json", "PS-04"), ("*.csv", "PS-05")],
)
def test_corrupted_evidence(tmp_path, filename, key):
    report = run(tmp_path)
    folder = next(tmp_path.rglob("report.json")).parent
    target = (
        next((folder / "publication" / "published").rglob(filename))
        if key == "PS-05"
        else next(folder.rglob(filename))
    )
    target.write_bytes(b"corrupt")
    assert statuses(verify(tmp_path, report))[key] == "FAIL"
    assert target.read_bytes() == b"corrupt"


def test_missing_evidence_is_read_only(tmp_path):
    checks = verify_persistence(
        tmp_path, storage="local", experiment_id=uuid4(), report_sha256="a" * 64
    )
    assert [row["status"] for row in checks] == ["FAIL"] + ["SKIPPED"] * 4
    assert not list(tmp_path.iterdir())


def test_interruption_at_control_installation(tmp_path, monkeypatch):
    from lakehouse_lab.generation import publication

    original = publication._install

    def interrupt(destination, *args, **kwargs):
        if destination.parent.name == "control":
            assert (
                len(list((destination.parent.parent / "published").rglob("*.csv"))) == 8
            )
            raise OSError(errno.EIO, "private")
        original(destination, *args, **kwargs)

    monkeypatch.setattr(publication, "_install", interrupt)
    report = run(tmp_path)
    observed = statuses(report["results"])
    assert observed["PB-01"] == observed["PB-02"] == "PASS"
    assert observed["PB-03"] == "ERROR"
    assert observed["PB-04"] == "PASS"
    assert observed["PB-05"] == observed["PB-06"] == "SKIPPED"
    assert not list(tmp_path.glob("**/control/*.json"))
    assert statuses(verify(tmp_path, report))["PS-05"] == "SKIPPED"


def test_mismatched_digest_blocks_downstream_checks(tmp_path):
    report = run(tmp_path)
    report["report_sha256"] = "0" * 64
    assert statuses(verify(tmp_path, report))["PS-03"] == "FAIL"
    report["report_sha256"] = "invalid"
    with pytest.raises(ValueError):
        verify(tmp_path, report)


def test_rejected_report_write_is_fatal(tmp_path, monkeypatch):
    original = filesystem._write

    def refuse(path, data):
        return path.name != "report.json" and original(path, data)

    monkeypatch.setattr(filesystem, "_write", refuse)
    with pytest.raises(FileIntegrityError):
        run(tmp_path)


def test_probes_stop_after_budget_and_preserve_report(tmp_path, monkeypatch):
    from lakehouse_lab.diagnostics import probes

    original = filesystem._basic

    def expire(suite, folder):
        original(suite, folder)
        monkeypatch.setattr(probes, "perf_counter", lambda: suite.deadline + 1)

    monkeypatch.setattr(filesystem, "_basic", expire)
    rows = run(tmp_path)["results"]
    assert len(rows) == 40
    assert all(item["reason"] == "budget" for item in rows[16:])
    assert not list(tmp_path.rglob("publication"))
