from dataclasses import replace
from uuid import UUID

import pytest

from lakehouse_lab.generation import GenerationConfig, execute_generation
from lakehouse_lab.generation.state import (
    NextIdentifiers,
    ReservationConfig,
    StateError,
)
from lakehouse_lab.generation.state_store import StateStore


def test_six_attempts_three_deliveries(tmp_path):
    config = GenerationConfig()
    roots = dict(
        state_root=tmp_path / "state",
        staging_root=tmp_path / "stage",
        output_root=tmp_path / "out",
    )
    store = StateStore(roots["state_root"], config.source_system)
    store.initialize(config)
    initial = ReservationConfig(config, rows_per_file=1000)
    incremental = ReservationConfig(
        replace(config, trials=2), mode="incremental", rows_per_file=1000
    )
    results = {}
    for key in (3, 3, 2, 2, 1, 3):
        settings = initial if key == 3 else incremental
        before = store.state_path.read_bytes()
        result = execute_generation(UUID(int=key), settings, **roots)
        if key in results:
            assert result == replace(results[key], status="already_completed")
            assert store.state_path.read_bytes() == before
        else:
            assert result.status == "published"
            assert result.revision == len(results) + 1
            results[key] = result
    state, _ = store.load()
    assert state.pending_request is None
    assert state.revision == len(state.completed_requests) == 3
    assert state.next_identifiers == NextIdentifiers(15, 2101, 8401)
    assert sum(item.record_count for item in results.values()) == 10627
    assert len(list(roots["output_root"].rglob("*.csv"))) == 22
    assert len(list((roots["output_root"] / "control").glob("*.json"))) == 3
    conflict = replace(
        incremental,
        generation=replace(incremental.generation, batch_id=results[3].batch_id),
    )
    with pytest.raises(StateError):
        execute_generation(UUID(int=4), conflict, **roots)
    assert store.load()[0] == state
