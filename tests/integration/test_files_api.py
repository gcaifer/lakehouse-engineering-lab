"""Check local publication, fault detection and recovery with real batch bytes."""

import json
import socket
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

import pytest

from lakehouse_lab.delivery import FileIntegrityError, verify_batch
from lakehouse_lab.diagnostics import files_api as experiment
from lakehouse_lab.diagnostics.filesystem import _prepare_fixture

KEY = UUID(int=17)


@pytest.mark.parametrize("policy", ["discard", "retain", "expose"])
def test_incomplete_requests_and_complete_short_body(policy, monkeypatch):
    monkeypatch.setattr(
        socket, "socket", lambda *a, **kw: pytest.fail("Network access")
    )
    report = experiment.run_files_api_experiment(incomplete=policy)
    assert report["transport"] == "simulated" and report["incomplete"] == policy
    assert "files.invalid" not in json.dumps(report)
    results = {row["test_id"]: row["status"] for row in report["results"]}
    expected = {f"FA-{i:02}": "PASS" for i in range(1, 12)}
    if policy != "discard":
        expected.update(dict.fromkeys(["FA-07", "FA-08", "FA-09"], "FAIL"))
    assert results == expected
    observations = report["observations"]
    for case in ("csv", "manifest", "manifest_no_lf"):
        item = observations[case]
        assert 0 < item["received"] < item["declared"]
        assert item["during"]["bytes"] == ("prefix" if policy == "expose" else "absent")
        if policy == "discard":
            assert item["after"] == {"bytes": "absent"}
            assert item["retry"] == "created"
        else:
            assert item["after"]["bytes"] == "prefix"
            assert item["retry"] == "blocked" and item["prefix_preserved"]
    if policy != "discard":
        assert observations["manifest"]["after"]["reader"] == "rejected"
        assert observations["manifest_no_lf"]["after"]["reader"] == "accepted"
    partial = observations["manifest_no_lf"]
    assert partial["received"] == partial["declared"] - 1
    assert observations["short_body"] == {
        "received": partial["received"],
        "declared": partial["received"],
        "status": 200,
        "reader": "accepted",
    }


def test_manifest_last_replay_and_independent_verification(tmp_path):
    requests = []

    def send(request):
        assert not marker.exists()
        if request.full_url.endswith(".json"):
            for entry in batch.manifest.files:
                experiment.verify_file(tmp_path / entry.path, entry, batch.manifest)
        requests.append(request.full_url)
        return experiment._receive(tmp_path, request)

    def no_write(request):
        pytest.fail("Unexpected replay write")

    with TemporaryDirectory() as staging:
        batch = _prepare_fixture(staging, KEY)
        marker = tmp_path / "control" / f"{KEY}.json"
        digest = experiment._digest(batch)
        assert experiment._publish(tmp_path, batch, send)
        assert len(requests) == 9
        assert requests[-1].endswith(f"/control/{KEY}.json")
    assert not Path(staging).exists()
    assert experiment._publish(tmp_path, batch, no_write)
    assert experiment._verify(tmp_path, KEY, digest)
    marker.write_bytes(marker.read_bytes()[:-1])
    assert verify_batch(marker, tmp_path) == batch.manifest
    with pytest.raises(FileIntegrityError):
        experiment._verify(tmp_path, KEY, digest)
    with pytest.raises(FileIntegrityError):
        experiment._publish(tmp_path, batch, no_write)


@pytest.mark.parametrize("corrupt", ["csv", "manifest"])
def test_changed_staging_cannot_signal_completion(tmp_path, corrupt):
    batch = _prepare_fixture(str(tmp_path / "stage"), KEY)
    out = tmp_path / "destination"
    entry = batch.manifest.files[0]
    path = batch.batch_directory / "manifest.json"
    if corrupt == "csv":
        path = batch.batch_directory / entry.entity / Path(entry.path).name
    path.write_bytes(path.read_bytes()[:-1])
    with pytest.raises(FileIntegrityError):
        experiment._publish(
            out, batch, lambda request: experiment._receive(out, request)
        )
    assert not out.exists()


def test_damage_before_manifest_blocks_completion(tmp_path):
    batch = _prepare_fixture(str(tmp_path / "stage"), KEY)
    out = tmp_path / "destination"
    first, last = batch.manifest.files[0], batch.manifest.files[-1]

    def damage(request):
        status = experiment._receive(out, request)
        if request.full_url.endswith(last.path):
            (out / first.path).write_bytes(b"damaged")
        return status

    with pytest.raises(FileIntegrityError, match="checksum"):
        experiment._publish(out, batch, damage)
    assert not (out / "control").exists()


@pytest.mark.parametrize("marker", [False, True])
@pytest.mark.parametrize("policy", ["discard", "retain"])
def test_restart_from_new_staging_preserves_existing_files(tmp_path, marker, policy):
    out = tmp_path / "destination"
    control = out / "control" / f"{KEY}.json"
    with TemporaryDirectory() as staging:
        batch = _prepare_fixture(staging, KEY)
        relative = f"control/{KEY}.json" if marker else batch.manifest.files[-1].path

        def interrupt(request):
            cut = len(request.data) - 1 if request.full_url.endswith(relative) else None
            return experiment._receive(out, request, cut=cut, incomplete=policy)

        error = (
            ConnectionAbortedError
            if policy == "discard"
            else experiment.PublicationConflictError
        )
        with pytest.raises(error):
            experiment._publish(out, batch, interrupt)

    assert control.exists() == (marker and policy == "retain")
    before = {
        p: (p.stat().st_ino, p.read_bytes()) for p in out.rglob("*") if p.is_file()
    }
    assert before
    fresh = _prepare_fixture(str(tmp_path / "new-staging"), KEY)

    def send(request):
        return experiment._receive(out, request)

    if policy == "discard":
        assert experiment._publish(out, fresh, send)
        assert verify_batch(control, out) == batch.manifest
    else:
        error = FileIntegrityError if marker else experiment.PublicationConflictError
        with pytest.raises(error):
            experiment._publish(out, fresh, send)
        assert set(before) == {p for p in out.rglob("*") if p.is_file()}
    for path, original in before.items():
        assert (path.stat().st_ino, path.read_bytes()) == original
