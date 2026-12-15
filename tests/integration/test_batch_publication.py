import json
import shutil
from pathlib import Path

import pytest

from lakehouse_lab.delivery import (
    FileIntegrityError,
    ManifestValidationError,
    PublicationConflictError,
    verify_batch,
)
from lakehouse_lab.generation import (
    AnomalyConfig,
    GenerationConfig,
    generate_dataset,
    inject_anomalies,
    prepare_batch,
    publication,
    publish_batch,
    serialize_dataset,
    to_source_records,
)


@pytest.fixture
def source():
    return to_source_records(
        generate_dataset(
            GenerationConfig(
                trials=1, genotypes_per_crop=2, genotypes_per_trial=2, replications=1
            )
        )
    )


@pytest.fixture
def staged(tmp_path, source):
    return serialize_dataset(source, tmp_path / "staging")


@pytest.fixture
def prepared(staged):
    return prepare_batch(staged)


def test_independent_publication_and_retry(tmp_path, prepared, staged):
    batch = prepared.batch_directory
    assert prepare_batch(staged) == prepared
    result = publish_batch(batch, tmp_path)
    assert result.status == "published"
    assert (result.files_published, result.files_reused) == (8, 0)
    assert result.record_count == staged.record_count
    assert result.manifest_path.read_bytes() == (batch / "manifest.json").read_bytes()
    files = list((tmp_path / "published").rglob("*.csv")) + [result.manifest_path]
    before = [p.stat().st_ino for p in files]
    retry = publish_batch(batch, tmp_path)
    assert retry.status == "already_published"
    assert (retry.files_published, retry.files_reused) == (0, 8)
    assert before == [p.stat().st_ino for p in files]
    staged.files[0].path.write_bytes(b"changed")
    assert verify_batch(result.manifest_path, tmp_path) == prepared.manifest
    shutil.rmtree(batch)
    assert verify_batch(result.manifest_path, tmp_path) == prepared.manifest


def test_anomalies_multiline_and_parts(tmp_path):
    clean = generate_dataset(GenerationConfig())
    injected = inject_anomalies(
        clean,
        AnomalyConfig(
            enabled=True,
            duplicate_record=0.01,
            invalid_date=0.01,
            invalid_data_type=0.01,
            missing_value=0.02,
        ),
    )
    injected.dataset.locations[0]["location_name"] = 'Alpha, "North"\nField'
    batch = prepare_batch(
        serialize_dataset(injected.dataset, tmp_path / "staging", 1000)
    )
    result = publish_batch(batch.batch_directory, tmp_path)
    assert (result.files_published, result.record_count) == (15, 7683)
    assert verify_batch(result.manifest_path, tmp_path) == batch.manifest
    data = json.loads(result.manifest_path.read_bytes())
    assert set(data) == {
        "files",
        "mode",
        "schema_version",
        "batch_id",
        "generated_at",
        "source_system",
    }
    assert all(
        set(item) == {"entity", "path", "record_count", "sha256"}
        for item in data["files"]
    )
    assert len(list((tmp_path / "published").rglob("*.*"))) == 15


@pytest.mark.parametrize("failure_after", [3, 8])
def test_interrupted_install_resume_and_replay(
    tmp_path, prepared, monkeypatch, failure_after
):
    batch = prepared.batch_directory
    original = publication.os.link
    installed = 0

    def interrupt(src, dst):
        nonlocal installed
        if installed == failure_after:
            raise OSError("simulated interruption")
        original(src, dst)
        installed += 1

    with monkeypatch.context() as patch:
        patch.setattr(publication.os, "link", interrupt)
        with pytest.raises(OSError, match="simulated"):
            publish_batch(batch, tmp_path)
    assert not list((tmp_path / "control").glob("*.json"))
    assert not list(tmp_path.rglob(".pending-*"))
    assert len(list((tmp_path / "published").rglob("*.csv"))) == failure_after
    resumed = publish_batch(batch, tmp_path)
    assert resumed.status == "resumed"
    assert resumed.files_published == 8 - failure_after
    assert resumed.files_reused == failure_after
    assert publish_batch(batch, tmp_path).status == "already_published"


def test_missing_inventory(tmp_path, staged):
    with pytest.raises(ManifestValidationError):
        publish_batch(staged.batch_directory, tmp_path)
    assert not (tmp_path / "published").exists()


@pytest.mark.parametrize("problem", ["header", "count", "metadata", "missing", "width"])
def test_invalid_staging_before_prepare(staged, problem):
    part = staged.files[-1]
    raw = part.path.read_bytes()
    if problem == "header":
        part.path.write_bytes(raw.replace(b"plot_id", b"plot"))
    elif problem == "metadata":
        part.path.write_bytes(raw.replace(b"synthetic_field_trials", b"other"))
    elif problem == "count":
        part.path.write_bytes(raw + raw.splitlines(keepends=True)[1])
    elif problem == "width":
        part.path.write_bytes(raw + b"too,few\n")
    else:
        part.path.unlink()
    with pytest.raises(FileIntegrityError):
        prepare_batch(staged)
    assert not (staged.batch_directory / "manifest.json").exists()


def test_tampered_staging_blocks_publication(tmp_path, staged, prepared):
    staged.files[-1].path.write_bytes(b"invalid")
    with pytest.raises(FileIntegrityError):
        publish_batch(prepared.batch_directory, tmp_path)
    assert not (tmp_path / "published").exists()


@pytest.mark.parametrize("completed", [False, True])
def test_conflicting_delivery(tmp_path, source, prepared, completed):
    path = tmp_path / prepared.manifest.files[-1].path
    if completed:
        publish_batch(prepared.batch_directory, tmp_path)
    else:
        path.parent.mkdir(parents=True)
        path.write_bytes(b"unexpected")
    snapshot = path.read_bytes()
    source.observations[0]["observed_value"] = "999.00"
    other = prepare_batch(serialize_dataset(source, tmp_path / "other"))
    with pytest.raises(PublicationConflictError):
        publish_batch(other.batch_directory, tmp_path)
    assert path.read_bytes() == snapshot
    if not completed:
        assert not (tmp_path / "control").exists()


@pytest.mark.parametrize("damage", ["missing", "edited", "manifest"])
def test_completed_batch_is_never_repaired(tmp_path, prepared, damage):
    result = publish_batch(prepared.batch_directory, tmp_path)
    path = tmp_path / prepared.manifest.files[0].path
    error = FileIntegrityError
    if damage == "missing":
        path.unlink()
    elif damage == "edited":
        path.write_bytes(b"changed")
    else:
        result.manifest_path.write_bytes(b"{")
        error = ManifestValidationError
    with pytest.raises(error):
        verify_batch(result.manifest_path, tmp_path)
    with pytest.raises(error):
        publish_batch(prepared.batch_directory, tmp_path)


def test_destination_race_keeps_existing_content(tmp_path, prepared, monkeypatch):
    original = publication.os.link

    def race(src, dst):
        dst.write_bytes(b"existing")
        original(src, dst)

    monkeypatch.setattr(publication.os, "link", race)
    with pytest.raises(PublicationConflictError):
        publish_batch(prepared.batch_directory, tmp_path)
    assert (tmp_path / prepared.manifest.files[0].path).read_bytes() == b"existing"
    assert not (tmp_path / "control").exists()


def test_restart_after_completion_signal(tmp_path, prepared, monkeypatch):
    original = publication.os.link

    def stop_after_commit(src, dst):
        original(src, dst)
        if dst.suffix == ".json":
            assert Path(src).parent == tmp_path
            raise OSError("after commit")

    with monkeypatch.context() as patch:
        patch.setattr(publication.os, "link", stop_after_commit)
        with pytest.raises(OSError, match="after commit"):
            publish_batch(prepared.batch_directory, tmp_path)
    result = publish_batch(prepared.batch_directory, tmp_path)
    assert result.status == "already_published"
    assert result.files_published == 0


def test_conflicting_partial_layout(tmp_path, prepared):
    stale = tmp_path / "published" / prepared.manifest.batch_id / "crops" / "old.csv"
    stale.parent.mkdir(parents=True)
    stale.write_text("old")
    with pytest.raises(PublicationConflictError):
        publish_batch(prepared.batch_directory, tmp_path)
    assert list((tmp_path / "published").rglob("*.csv")) == [stale]


@pytest.mark.parametrize("suffix", [b"", b"\r\n"])
def test_invalid_csv_line_ending(staged, suffix):
    path = staged.files[-1].path
    path.write_bytes(path.read_bytes()[:-1] + suffix)
    with pytest.raises(FileIntegrityError, match="LF"):
        prepare_batch(staged)


def test_copy_corruption_never_installs(tmp_path, prepared, monkeypatch):
    monkeypatch.setattr(
        publication.shutil, "copyfileobj", lambda src, dst: dst.write(b"partial")
    )
    with pytest.raises(FileIntegrityError, match="checksum"):
        publish_batch(prepared.batch_directory, tmp_path)
    assert not list((tmp_path / "published").rglob("*.csv"))
    assert not (tmp_path / "control").exists()


def test_unlisted_parts_are_ignored_by_consumer(tmp_path, prepared):
    result = publish_batch(prepared.batch_directory, tmp_path)
    extra = tmp_path / "published" / result.batch_id / "extra.csv"
    extra.write_text("unlisted")
    assert verify_batch(result.manifest_path, tmp_path) == prepared.manifest
