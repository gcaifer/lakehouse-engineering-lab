import json
from dataclasses import replace
from hashlib import sha256
from uuid import UUID, uuid4

import pytest

from lakehouse_lab.generation.state import ReservationConfig, StateError, canonical_json
from lakehouse_lab.generation.state_store import StateStore


@pytest.fixture
def committed(tmp_path, config, inventory):
    store = StateStore(tmp_path, config.source_system)
    store.initialize(config)
    request = store.reserve(uuid4(), ReservationConfig(config))
    verified = inventory(request)
    with pytest.raises(StateError, match="Manifest"):
        store.advance(request, replace(verified, source_system="other"))
    state = store.advance(request, verified)
    assert state == store.load()[0]
    (entry,) = state.completed_requests
    assert entry.manifest_sha256 == sha256(verified.to_bytes()).hexdigest()
    assert entry.configuration_sha256 == request.config.fingerprint
    assert entry.identifiers == request.identifiers
    return store


@pytest.mark.parametrize(
    "field,value",
    [
        ("revision", 2),
        ("record_count", -1),
        ("mode", "incremental"),
        ("file_count", True),
        ("generated_at", "2026-12-15T10:00:00"),
        ("manifest_sha256", "bad"),
        ("configuration_sha256", None),
        ("batch_id", str(UUID(int=123))),
    ],
)
def test_invalid_history_with_recomputed_checksum(committed, field, value):
    path = committed.state_path
    data = json.loads(path.read_bytes())
    (entry,) = data["completed_requests"].values()
    entry[field] = value
    del data["state_sha256"]
    data["state_sha256"] = sha256(canonical_json(data)).hexdigest()
    path.write_bytes(canonical_json(data))
    with pytest.raises(StateError):
        committed.load()


def test_history_blocks_reused_ids_and_gaps(committed, config):
    state, _ = committed.load()
    (entry,) = state.completed_requests
    settings = ReservationConfig(config, mode="incremental")
    with pytest.raises(StateError):
        committed.reserve(uuid4(), settings)
    with pytest.raises(StateError):
        committed.reserve(
            entry.request_id,
            replace(settings, generation=replace(config, batch_id=None)),
        )
    with pytest.raises(StateError, match="Discontinuous"):
        replace(
            state,
            completed_requests=(
                replace(
                    entry,
                    identifiers=replace(
                        entry.identifiers,
                        start=replace(entry.identifiers.start, trial=2),
                    ),
                ),
            ),
        )
    with pytest.raises(StateError, match="Duplicate"):
        replace(state, completed_requests=(entry, entry))
    assert committed.load()[0] == state
