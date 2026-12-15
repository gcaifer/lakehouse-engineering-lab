import json
from dataclasses import replace

import pytest

from lakehouse_lab.delivery import (
    BatchManifest,
    FileEntry,
    ManifestValidationError,
    read_manifest,
)
from lakehouse_lab.delivery.schema import COLUMNS

BATCH = "550e8400-e29b-41d4-a716-446655440000"


@pytest.fixture
def manifest():
    files = tuple(
        FileEntry(
            entity,
            f"published/{BATCH}/{entity}/{entity}_20261215T120000Z_{BATCH}_0001.csv",
            1,
            "a" * 64,
        )
        for entity in COLUMNS
    )
    return BatchManifest(
        "1.0.0", BATCH, "synthetic", "2026-12-15T12:00:00Z", "initial", files
    )


def test_round_trip(manifest, tmp_path):
    path = tmp_path / "manifest.json"
    path.write_bytes(manifest.to_bytes())
    loaded = read_manifest(path)
    assert loaded == manifest
    assert loaded.to_bytes() == path.read_bytes()
    assert loaded.record_count == 8


@pytest.mark.parametrize(
    "invalid",
    [
        {"schema_version": "2.0.0"},
        {"batch_id": "../other"},
        {"mode": "incremental"},
        {"source_system": " "},
        {"generated_at": "2025-02-29T00:00:00Z"},
        {"files": []},
        {"files": {}},
        {"files": [None]},
        {"anomaly_labels": []},
    ],
)
def test_invalid_batch(manifest, tmp_path, invalid):
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(json.loads(manifest.to_bytes()) | invalid))
    with pytest.raises(ManifestValidationError):
        read_manifest(path)


@pytest.mark.parametrize(
    "invalid",
    [
        {"entity": "other"},
        {"sha256": "F" * 64},
        {"sha256": "abc"},
        {"record_count": True},
        {"record_count": -1},
        {"record_count": 1.5},
        {"path": "/tmp/untrusted.csv"},
        {"path": "../published/other.csv"},
        {"path": None},
        {"unexpected": True},
    ],
)
def test_invalid_entry(manifest, tmp_path, invalid):
    path = tmp_path / "manifest.json"
    data = json.loads(manifest.to_bytes())
    data["files"][0].update(invalid)
    path.write_text(json.dumps(data))
    with pytest.raises(ManifestValidationError):
        read_manifest(path)


def test_inventory_completeness(manifest):
    first, *rest = manifest.files
    gap = replace(first, path=first.path.replace("_0001", "_0003"))
    for files in (tuple(rest), (*manifest.files, first), (*manifest.files, gap)):
        with pytest.raises(ManifestValidationError):
            replace(manifest, files=files)


@pytest.mark.parametrize(
    "raw", [b"{", b"{}", b"[]", b'{"files":[],"files":[]}', b"\xff"]
)
def test_malformed_json(tmp_path, raw):
    path = tmp_path / "manifest.json"
    path.write_bytes(raw)
    with pytest.raises(ManifestValidationError):
        read_manifest(path)


def test_incremental_inventory(manifest):
    files = tuple(
        f for f in manifest.files if f.entity in {"trials", "plots", "observations"}
    )
    incremental = replace(manifest, mode="incremental", files=files)
    with pytest.raises(ManifestValidationError):
        replace(incremental, files=(replace(files[0], record_count=0), *files[1:]))
    for invalid in (
        {"mode": "initial"},
        {"mode": "unknown"},
        {"files": files[:-1]},
        {"files": files + manifest.files[:1]},
    ):
        with pytest.raises(ManifestValidationError):
            replace(incremental, **invalid)
