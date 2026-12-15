from dataclasses import replace
from hashlib import sha256
from unittest.mock import create_autospec
from uuid import UUID, uuid4

import pytest

from lakehouse_lab.delivery import FileIntegrityError
from lakehouse_lab.generation import AnomalyConfig, execute_generation
from lakehouse_lab.generation.coordinator import coordinate_generation
from lakehouse_lab.generation.reference_data import ReferenceData
from lakehouse_lab.generation.state import ReservationConfig, SourceState, StateError
from lakehouse_lab.generation.state_store import StateStore
from lakehouse_lab.generation.storage import BatchPublisher, SourceStateRepository


@pytest.fixture
def roots(tmp_path):
    return dict(
        state_root=tmp_path / "state",
        staging_root=tmp_path / "stage",
        output_root=tmp_path / "out",
    )


def test_injected_storage_handles_generation_and_replay(tmp_path, config):
    key = UUID(int=42)
    settings = ReservationConfig(config)
    initial = SourceState(config.source_system, "0" * 64)
    references = ReferenceData.from_config(config)
    reserved = initial.reserve(key, settings)
    repository = create_autospec(SourceStateRepository, instance=True, spec_set=True)
    repository.load.return_value = initial, references
    repository.reserve.return_value = reserved.pending_request

    def advance(pending, manifest):
        committed = reserved.advance(pending, manifest)
        repository.load.return_value = committed, references
        return committed

    repository.advance.side_effect = advance

    # Only staging is local. The coordinator cannot read the returned path.
    path = tmp_path / "unmounted" / "manifest.json"
    publisher = create_autospec(BatchPublisher, instance=True, spec_set=True)
    publisher.publish.return_value.status = "published"

    def verify(batch_id, *, expected_manifest_sha256):
        (prepared,) = publisher.publish.call_args.args
        assert batch_id == config.batch_id
        assert (
            expected_manifest_sha256 == sha256(prepared.manifest.to_bytes()).hexdigest()
        )
        return prepared.manifest, path

    publisher.verify.side_effect = verify
    storage = dict(repository=repository, publisher=publisher, staging_root=tmp_path)
    result = coordinate_generation(key, settings, **storage)
    assert result.status == "published" and result.manifest_path == path
    assert not path.exists()

    replay = coordinate_generation(key, settings, **storage)
    assert replay == replace(result, status="already_completed")
    assert publisher.verify.call_count == 2
    publisher.publish.assert_called_once()
    repository.reserve.assert_called_once_with(key, settings)
    repository.advance.assert_called_once()


def test_wrong_repository_is_rejected_before_reservation(tmp_path, config):
    repository = create_autospec(SourceStateRepository, instance=True, spec_set=True)
    repository.load.return_value = (
        SourceState("other", "0" * 64),
        ReferenceData.from_config(config),
    )
    publisher = create_autospec(BatchPublisher, instance=True, spec_set=True)
    with pytest.raises(StateError, match="another source"):
        coordinate_generation(
            UUID(int=42),
            ReservationConfig(config),
            repository=repository,
            publisher=publisher,
            staging_root=tmp_path,
        )
    repository.reserve.assert_not_called()
    publisher.publish.assert_not_called()
    publisher.verify.assert_not_called()


def test_missing_and_legacy_state_remain_untouched(roots, config):
    store = StateStore(roots["state_root"], config.source_system)
    settings = ReservationConfig(config)
    with pytest.raises(StateError, match="Missing"):
        execute_generation(uuid4(), settings, **roots)
    assert not store.directory.exists()
    store.initialize(config)
    legacy = b'{"state_version":"1.0.0"}'
    store.state_path.write_bytes(legacy)
    with pytest.raises(StateError, match="version"):
        execute_generation(uuid4(), settings, **roots)
    assert store.state_path.read_bytes() == legacy


def test_impossible_requests_leave_no_pending_state(roots, config):
    store = StateStore(roots["state_root"], config.source_system)
    initial = store.initialize(config)
    for settings in (
        ReservationConfig(config, anomalies=AnomalyConfig(enabled=True, outlier=0.5)),
        ReservationConfig(replace(config, trials=400), rows_per_file=1),
    ):
        with pytest.raises(StateError):
            execute_generation(uuid4(), settings, **roots)
        assert store.load()[0] == initial


@pytest.mark.parametrize("damage", ["manifest", "missing", "csv"])
def test_completed_request_fails_closed(roots, config, damage):
    store = StateStore(roots["state_root"], config.source_system)
    store.initialize(config)
    key = uuid4()
    settings = ReservationConfig(config)
    result = execute_generation(key, settings, **roots)
    state = store.state_path.read_bytes()
    with pytest.raises(StateError, match="configuration"):
        execute_generation(key, replace(settings, rows_per_file=12), **roots)
    path = result.manifest_path
    if damage == "missing":
        path.unlink()
    elif damage == "csv":
        next((roots["output_root"] / "published").rglob("*.csv")).write_bytes(b"bad")
    else:
        path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(FileIntegrityError):
        execute_generation(key, settings, **roots)
    assert store.state_path.read_bytes() == state
    assert len(list((roots["staging_root"] / str(key)).iterdir())) == 1
