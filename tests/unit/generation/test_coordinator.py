from dataclasses import replace
from uuid import uuid4

import pytest

from lakehouse_lab.delivery import FileIntegrityError
from lakehouse_lab.generation import AnomalyConfig, execute_generation
from lakehouse_lab.generation.state import ReservationConfig, StateError
from lakehouse_lab.generation.state_store import StateStore


@pytest.fixture
def roots(tmp_path):
    return dict(
        state_root=tmp_path / "state",
        staging_root=tmp_path / "stage",
        output_root=tmp_path / "out",
    )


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
