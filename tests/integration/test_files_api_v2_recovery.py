"""Run the complete offline v2 matrix and verify real files with fresh processes."""

import json
import socket
from hashlib import sha256
from pathlib import Path
from time import perf_counter

import pytest

from lakehouse_lab.delivery import (
    FileIntegrityError,
    PublicationConflictError,
    verify_batch,
)
from lakehouse_lab.diagnostics import files_api_v2_recovery as v2


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(
        socket, "socket", lambda *a, **kw: pytest.fail("Network access")
    )


@pytest.fixture(scope="module")
def matrix():
    readers = []
    spawn = v2.subprocess.run

    def observe(*args, **kwargs):
        readers.append(json.loads(kwargs["input"])[0])
        return spawn(*args, **kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(socket, "socket", lambda *a, **kw: pytest.fail("Network access"))
        patch.setattr(v2.subprocess, "run", observe)
        report = v2.run_files_api_v2_recovery()
    assert report["transport"] == "simulated" and report["api_version"] == "v2"
    assert len(readers) == 9 * 3 + 2 * 2 + 6
    assert len(set(readers)) == 17
    assert all(not Path(root).exists() for root in readers)
    serialized = json.dumps(report)
    for private in (
        str(v2._KEY),
        *readers,
        "files.invalid",
        "CRP001",
        "published/",
        "Bearer",
    ):
        assert private not in serialized

    return report


def test_full_matrix_detects_six_unsafe_outcomes(matrix):
    report = matrix
    results = {r["operation"]: r["status"] for r in report["results"]}
    obs = report["observations"]
    assert len(results) == len(obs) == 17
    assert {k for k, status in results.items() if status == "FAIL"} == {
        f"{case}_{policy}"
        for case in ("csv", "manifest", "manifest_no_lf")
        for policy in ("retain", "expose")
    }
    assert list(results.values()).count("PASS") == 11


@pytest.fixture
def fixture_bytes(tmp_path):
    batch = v2._prepare_fixture(str(tmp_path), v2._KEY)
    assert len(batch.manifest.files) == 8
    csv = v2._staged_bytes(batch, batch.manifest.files[-1])
    manifest = batch.manifest.to_bytes()
    return csv, manifest


def test_interruptions_reconcile_only_absent_paths(matrix, fixture_bytes):
    obs = matrix["observations"]
    csv, manifest = fixture_bytes
    for case, raw in (
        ("csv", csv),
        ("manifest", manifest),
        ("manifest_no_lf", manifest),
    ):
        prefix = raw[:-1] if case == "manifest_no_lf" else raw[: len(raw) // 2]
        for policy in ("discard", "retain", "expose"):
            row = obs[f"{case}_{policy}"]
            assert (row["declared"], row["received"]) == (len(raw), len(prefix))
            assert row["initial_puts"] == (8 if case == "csv" else 9)
            assert row["preserved"]
            for stage in ("during", "after"):
                visible = policy == "expose" or (
                    policy == "retain" and stage == "after"
                )
                assert row[stage] == {
                    "state": "prefix" if visible else "absent",
                    "length": len(prefix) if visible else None,
                    "sha256": sha256(prefix).hexdigest() if visible else None,
                    "reader": "rejected",
                }
            if policy == "discard":
                assert row["recovery"] == "created"
                assert row["recovery_puts"] == (2 if case == "csv" else 1)
                assert row["target_puts"] == 2 and row["replay_puts"] == 0
                assert row["final"] == {
                    "state": "complete",
                    "length": len(raw),
                    "sha256": sha256(raw).hexdigest(),
                    "reader": "accepted",
                }
            else:
                assert row["recovery"] == "blocked"
                assert row["recovery_puts"] == 0 and row["target_puts"] == 1
                assert row["final"] == row["after"]


def test_lost_acknowledgements_reuse_original_destinations(matrix):
    obs = matrix["observations"]
    for case in ("lost_csv", "lost_manifest"):
        row = obs[case]
        assert row["received"] == row["declared"]
        assert row["recovery"] == "reused" and row["preserved"]
        assert row["recovery_puts"] == (1 if case == "lost_csv" else 0)
        assert row["target_puts"] == 1 and row["replay_puts"] == 0
        assert row["after"]["state"] == "complete"
        assert row["after"]["reader"] == (
            "rejected" if case == "lost_csv" else "accepted"
        )
        assert row["final"] == row["after"] | {"reader": "accepted"}


def test_negative_controls_withhold_delivery(matrix, fixture_bytes):
    obs = matrix["observations"]
    csv, manifest = fixture_bytes
    short = obs["short_body"]
    assert short["http_status"] == 204 and short["initial_puts"] == 9
    assert short["declared"] == short["received"] == len(manifest) - 1
    assert short["final"] == obs["manifest_no_lf_expose"]["after"]
    assert obs["short_source"]["source_length"] == len(manifest) - 1
    assert obs["corruption"]["final"]["state"] == "different"
    assert obs["corruption"]["final"]["length"] == len(csv)
    for case in (
        "short_source",
        "corruption",
        "ambiguous_409",
        "denied_read",
        "read_timeout",
    ):
        row = obs[case]
        assert row["recovery"] == "stopped" and row["preserved"]
        assert row["initial_puts"] == row["target_puts"] == int(case == "ambiguous_409")
        assert row["final"]["reader"] == "rejected"


def test_restart_without_staging_and_manifest_last(tmp_path, monkeypatch):
    root = tmp_path / "delivery"
    staging = []
    prepare = v2._prepare_fixture
    marker = root / v2._MARKER

    def record(directory, key):
        assert all(not p.exists() for p in staging)
        staging.append(Path(directory))
        return prepare(directory, key)

    monkeypatch.setattr(v2, "_prepare_fixture", record)
    batch = prepare(str(tmp_path / "reference"), v2._KEY)
    digest = v2._digest(batch)
    store = v2._Receiver(root, perf_counter() + 60)
    put = store.put

    def check_order(relative, data):
        assert not marker.exists()
        if relative == v2._MARKER:
            for entry in batch.manifest.files:
                v2.verify_file(root / entry.path, entry, batch.manifest)
        return put(relative, data)

    store.put = check_order
    v2._restart(store, digest)
    assert store.puts == [e.path for e in batch.manifest.files] + [v2._MARKER]
    before = v2._snapshot(root)
    store.puts.clear()
    v2._restart(store, digest)
    assert not store.puts and v2._snapshot(root) == before
    assert len(set(staging)) == 2 and all(not p.exists() for p in staging)
    assert v2._reader(root, digest, store.deadline) == "accepted"
    marker.write_bytes(marker.read_bytes()[:-1])
    assert verify_batch(marker, root) == batch.manifest
    assert v2._reader(root, digest, store.deadline) == "rejected"


@pytest.mark.parametrize("damage", ["missing_csv", "changed_csv", "changed_marker"])
def test_replay_cannot_repair_a_damaged_completed_batch(tmp_path, damage):
    batch = v2._prepare_fixture(str(tmp_path / "stage"), v2._KEY)
    root = tmp_path / "out"
    store = v2._Receiver(root, perf_counter() + 60)
    digest = v2._digest(batch)
    v2._publish(store, batch, digest)
    file = root / batch.manifest.files[0].path
    if damage == "missing_csv":
        file.unlink()
    elif damage == "changed_csv":
        file.write_bytes(b"!" + file.read_bytes()[1:])
    else:
        marker = root / v2._MARKER
        marker.write_bytes(marker.read_bytes()[:-1])
    before = v2._snapshot(root)
    store.puts.clear()
    with pytest.raises(PublicationConflictError):
        v2._restart(store, digest)
    assert v2._snapshot(root) == before and not store.puts
    assert v2._reader(root, digest, store.deadline) == "rejected"


def test_preflight_checks_last_source_before_first_put(tmp_path):
    batch = v2._prepare_fixture(str(tmp_path / "stage"), v2._KEY)
    store = v2._Receiver(tmp_path / "out", perf_counter() + 60)
    last = batch.manifest.files[-1]
    file = batch.batch_directory / last.entity / Path(last.path).name
    file.write_bytes(file.read_bytes()[:-1])
    with pytest.raises(FileIntegrityError, match="staged CSV"):
        v2._publish(store, batch, v2._digest(batch))
    assert not store.puts and not store.root.exists()


def test_damage_before_marker_stops_publication(tmp_path, monkeypatch):
    batch = v2._prepare_fixture(str(tmp_path / "stage"), v2._KEY)
    store = v2._Receiver(tmp_path / "out", perf_counter() + 60)
    first, last = batch.manifest.files[0], batch.manifest.files[-1]
    put = store.put

    def damage(relative, data):
        response = put(relative, data)
        if relative == last.path:
            (store.root / first.path).write_bytes(b"damaged")
        return response

    monkeypatch.setattr(store, "put", damage)
    with pytest.raises(FileIntegrityError, match="checksum"):
        v2._publish(store, batch, v2._digest(batch))
    assert v2._MARKER not in store.puts and not (store.root / v2._MARKER).exists()
