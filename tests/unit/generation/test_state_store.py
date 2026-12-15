import json
from dataclasses import replace
from hashlib import sha256
from uuid import UUID

import pytest

from lakehouse_lab.generation import (
    AnomalyConfig,
    GenerationConfig,
    inject_anomalies,
    state_store,
)
from lakehouse_lab.generation.state import (
    NextIdentifiers,
    ReservationConfig,
    StateError,
    canonical_json,
)
from lakehouse_lab.generation.state_store import StateStore


@pytest.fixture
def store(tmp_path, config):
    result = StateStore(tmp_path, config.source_system)
    result.initialize(config)
    return result


def test_snapshot_contains_only_clean_references(store, dataset, config):
    original = store.reference_path.read_bytes()
    injected = inject_anomalies(
        dataset, AnomalyConfig(enabled=True, invalid_category=1)
    )
    assert all(r["region"] == "UNKNOWN_REGION" for r in injected.dataset.locations)
    state, refs = store.load()
    for name in ("crops", "seasons", "locations", "genotypes", "traits"):
        assert getattr(refs, name) == getattr(dataset, name)
    assert "observations" not in json.loads(original)
    assert state.reference_sha256 == sha256(original).hexdigest()
    with pytest.raises(FileExistsError):
        store.initialize(config)
    assert store.reference_path.read_bytes() == original


def test_pending_round_trip_and_conflict_detection(tmp_path, store, config, inventory):
    settings = ReservationConfig(
        config, anomalies=AnomalyConfig(enabled=True, duplicate_record=0.1)
    )
    key = UUID(int=123)
    pending = store.reserve(key, settings)
    assert (
        pending.batch_id == config.batch_id
        and pending.generated_at == config.generated_at
    )
    before = store.state_path.read_bytes()
    reopened = StateStore(tmp_path, config.source_system)
    assert reopened.reserve(key, settings) == pending
    with pytest.raises(StateError, match="pending"):
        reopened.reserve(UUID(int=234), settings)
    with pytest.raises(StateError, match="pending"):
        reopened.reserve(key, replace(settings, rows_per_file=1))
    assert before == store.state_path.read_bytes()
    manifest = inventory(pending)
    committed = reopened.advance(pending, manifest)
    assert store.load()[0] == committed
    assert committed.next_identifiers == NextIdentifiers(11, 81, 321)
    with pytest.raises(StateError):
        reopened.advance(pending, manifest)


def test_automatic_metadata_and_incremental_allocation(tmp_path, inventory):
    config = GenerationConfig()
    store = StateStore(tmp_path, config.source_system)
    store.initialize(config)
    initial = store.reserve(UUID(int=1), ReservationConfig(config))
    assert initial.batch_id.version == 4 and not initial.generated_at.microsecond
    assert store.load()[0].pending_request == initial
    store.advance(initial, inventory(initial))
    settings = ReservationConfig(replace(config, trials=2, seed=43), mode="incremental")
    with pytest.raises(StateError, match="redefine"):
        store.reserve(
            UUID(int=2), replace(settings, generation=replace(config, seasons=3))
        )
    pending = store.reserve(UUID(int=2), settings)
    assert pending.identifiers.stop == NextIdentifiers(13, 1801, 7201)
    assert store.load()[0].pending_request == pending


@pytest.mark.parametrize(
    "value", ["", "..", ".", "/tmp", "dir/other", "a\\b", "a\x00b", "a b"]
)
def test_unsafe_source_paths(tmp_path, value):
    with pytest.raises(StateError):
        StateStore(tmp_path, value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("target", ["state_path", "reference_path", "directory"])
def test_reject_symlinks(store, target):
    path = getattr(store, target)
    moved = path.rename(path.with_name("moved"))
    path.symlink_to(moved)
    with pytest.raises(StateError, match="Symlinks"):
        store.load()


@pytest.mark.parametrize("target", ["state_path", "reference_path"])
@pytest.mark.parametrize("damage", [None, b"bad", b"{}", b"\xff"])
def test_missing_or_corrupted_file_fails_closed(store, config, target, damage):
    path = getattr(store, target)
    if damage is None:
        path.unlink()
    else:
        path.write_bytes(damage)
    with pytest.raises(StateError):
        store.reserve(UUID(int=10), ReservationConfig(config))
    with pytest.raises(FileExistsError):
        store.initialize(config)


@pytest.mark.parametrize(
    "field,value",
    [
        ("state_version", "9.0.0"),
        ("state_sha256", "b" * 64),
        ("source_system", "foreign"),
        ("revision", False),
        ("next_identifiers", {"trial": 0}),
        ("last_completed_batch_id", "invalid"),
    ],
)
def test_invalid_state_fields(store, field, value):
    data = json.loads(store.state_path.read_bytes())
    data.pop("state_sha256")
    data[field] = value
    if field != "state_sha256":
        data["state_sha256"] = sha256(canonical_json(data)).hexdigest()
    store.state_path.write_bytes(canonical_json(data))
    with pytest.raises(StateError):
        store.load()


@pytest.mark.parametrize(
    "field", ["generator_version", "configuration_sha256", "request_id"]
)
def test_pending_corruption_even_with_valid_file_checksum(store, config, field):
    store.reserve(UUID(int=1), ReservationConfig(config))
    data = json.loads(store.state_path.read_bytes())
    data.pop("state_sha256")
    data["pending_request"][field] = "invalid"
    data["state_sha256"] = sha256(canonical_json(data)).hexdigest()
    store.state_path.write_bytes(canonical_json(data))
    with pytest.raises(StateError):
        store.load()


@pytest.mark.parametrize("after_replace", [False, True])
def test_interrupted_state_replacement(
    store, config, monkeypatch, after_replace, inventory
):
    request = store.reserve(UUID(int=10), ReservationConfig(config))
    manifest = inventory(request)
    original = state_store.os.replace

    def interrupt(src, dst):
        if after_replace:
            original(src, dst)
        raise OSError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(state_store.os, "replace", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            store.advance(request, manifest)
    recovered, _ = store.load()
    if after_replace:
        assert recovered.pending_request is None
        assert recovered.next_identifiers == request.identifiers.stop
        assert recovered.revision == 1
    else:
        assert recovered.pending_request == request
        assert recovered.next_identifiers == request.identifiers.start
        assert store.advance(request, manifest).revision == 1
    assert set(store.directory.iterdir()) == {store.state_path, store.reference_path}


def test_failed_initialization_does_not_reset_orphan_snapshot(
    tmp_path, config, monkeypatch
):
    store = StateStore(tmp_path, config.source_system)
    original = state_store.os.link

    def interrupt(src, dst):
        if dst == store.state_path:
            raise OSError("interrupted")
        original(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(state_store.os, "link", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            store.initialize(config)
    assert store.reference_path.is_file()
    with pytest.raises(StateError, match="Missing"):
        store.load()
    with pytest.raises(FileExistsError):
        store.initialize(config)


def test_invalid_initial_reference_configuration_keeps_state(store, config):
    previous = store.state_path.read_bytes()
    settings = ReservationConfig(replace(config, locations=config.locations + 1))
    with pytest.raises(StateError, match="reference snapshot"):
        store.reserve(UUID(int=5), settings)
    assert store.state_path.read_bytes() == previous
