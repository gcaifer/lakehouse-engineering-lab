"""Exercise the storage contracts with the local implementations."""

from dataclasses import replace
from hashlib import sha256
from uuid import UUID

import pytest

from lakehouse_lab.delivery import FileIntegrityError, PublicationConflictError
from lakehouse_lab.generation import (
    PreparedBatch,
    prepare_batch,
    serialize_dataset,
    to_source_records,
)
from lakehouse_lab.generation.history import RequestConflictError, StateError
from lakehouse_lab.generation.local_storage import LocalBatchPublisher
from lakehouse_lab.generation.state import ReservationConfig
from lakehouse_lab.generation.state_store import StateStore
from lakehouse_lab.generation.storage import BatchPublisher, SourceStateRepository


@pytest.fixture
def repository(tmp_path, config) -> SourceStateRepository:
    return StateStore(tmp_path / "state", config.source_system)


@pytest.fixture
def publisher(tmp_path) -> BatchPublisher:
    return LocalBatchPublisher(tmp_path / "out")


@pytest.fixture
def prepared(tmp_path, dataset) -> PreparedBatch:
    staged = serialize_dataset(to_source_records(dataset), tmp_path / "stage")
    return prepare_batch(staged)


def test_reserve_publish_and_replay(repository, publisher, config, prepared):
    initial = repository.initialize(config)
    settings = ReservationConfig(config)
    request_id = UUID(int=42)
    pending = repository.reserve(request_id, settings)
    assert repository.reserve(request_id, settings) == pending
    with pytest.raises(RequestConflictError):
        repository.reserve(request_id, replace(settings, rows_per_file=5))
    state, references = repository.load()
    assert state == replace(initial, pending_request=pending)

    result = publisher.publish(prepared)
    assert result.status == "published"
    assert publisher.publish(prepared).status == "already_published"
    digest = sha256(prepared.manifest.to_bytes()).hexdigest()
    verified, path = publisher.verify(pending.batch_id, expected_manifest_sha256=digest)
    assert (verified, path) == (prepared.manifest, result.manifest_path)

    committed = repository.advance(pending, verified)
    assert committed.revision == 1
    assert committed.pending_request is None
    assert committed.next_identifiers == pending.identifiers.stop
    with pytest.raises(StateError):
        repository.advance(pending, verified)
    assert repository.load() == (committed, references)

    prepared.batch_directory.rename(prepared.batch_directory.with_name("offline"))
    (entry,) = committed.completed_requests
    assert publisher.verify(
        entry.batch_id, expected_manifest_sha256=entry.manifest_sha256
    ) == (verified, path)


def test_mismatched_prepared_inventory_writes_nothing(tmp_path, publisher, prepared):
    other = replace(prepared.manifest, source_system="other")
    with pytest.raises(FileIntegrityError):
        publisher.publish(replace(prepared, manifest=other))
    assert not (tmp_path / "out").exists()


def test_conflicting_partial_file_is_preserved(tmp_path, publisher, prepared):
    part = prepared.manifest.files[0]
    path = tmp_path / "out" / part.path
    path.parent.mkdir(parents=True)
    path.write_bytes(b"conflict")
    with pytest.raises(PublicationConflictError):
        publisher.publish(prepared)
    assert path.read_bytes() == b"conflict"
    assert not (tmp_path / "out" / "control").exists()


def test_resume_reuses_matching_partial_file(tmp_path, publisher, prepared):
    part = prepared.manifest.files[0]
    path = tmp_path / "out" / part.path
    path.parent.mkdir(parents=True)
    staged = prepared.batch_directory / part.entity / path.name
    path.write_bytes(staged.read_bytes())
    inode = path.stat().st_ino
    result = publisher.publish(prepared)
    assert result.status == "resumed" and result.files_reused == 1
    assert path.stat().st_ino == inode


def test_equivalent_json_with_changed_bytes_is_a_conflict(publisher, prepared):
    result = publisher.publish(prepared)
    original = prepared.manifest.to_bytes()
    result.manifest_path.write_bytes(original + b" ")
    with pytest.raises(PublicationConflictError):
        publisher.publish(prepared)
    with pytest.raises(FileIntegrityError):
        publisher.verify(
            UUID(result.batch_id), expected_manifest_sha256=sha256(original).hexdigest()
        )
    assert result.manifest_path.read_bytes() == original + b" "


@pytest.mark.parametrize(
    "damage", ["missing", "symlink", "csv", "wrong_batch", "wrong_digest"]
)
def test_verify_rejects_damaged_or_misplaced_evidence(
    tmp_path, publisher, prepared, damage
):
    result = publisher.publish(prepared)
    path = result.manifest_path
    batch_id = UUID(result.batch_id)
    digest = sha256(prepared.manifest.to_bytes()).hexdigest()
    if damage == "missing":
        path.unlink()
    elif damage == "symlink":
        moved = path.rename(tmp_path / "other.json")
        path.symlink_to(moved)
    elif damage == "csv":
        (tmp_path / "out" / prepared.manifest.files[0].path).write_bytes(b"bad")
    elif damage == "wrong_batch":
        batch_id = UUID(int=99)
        path.rename(path.with_name(f"{batch_id}.json"))
    else:
        digest = "0" * 64
    with pytest.raises(FileIntegrityError):
        publisher.verify(batch_id, expected_manifest_sha256=digest)
