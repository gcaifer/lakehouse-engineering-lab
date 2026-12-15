from dataclasses import replace
from uuid import uuid4

import pytest

from lakehouse_lab.generation import (
    AnomalyConfig,
    GenerationConfig,
    generate_dataset,
    generate_reserved_dataset,
    inject_anomalies,
    serialize_dataset,
    to_source_records,
)
from lakehouse_lab.generation.state import ReservationConfig, StateError
from lakehouse_lab.generation.state_store import StateStore


@pytest.fixture
def reservation(tmp_path, inventory):
    config = GenerationConfig()
    store = StateStore(tmp_path, config.source_system)
    store.initialize(config)
    initial = store.reserve(uuid4(), ReservationConfig(config))
    store.advance(initial, inventory(initial))
    anomalies = AnomalyConfig(
        enabled=True, duplicate_record=0.01, broken_reference=0.01
    )
    settings = ReservationConfig(
        replace(config, trials=2, seed=99), mode="incremental", anomalies=anomalies
    )
    return store.reserve(uuid4(), settings), store.load()[1]


def test_incremental_anomalies(reservation, tmp_path):
    pending, refs = reservation
    data = generate_reserved_dataset(pending, refs)
    assert data.locations is refs.locations
    assert data.observations[0].observation_id == "OBS006001"
    assert data.plots[0].plot_id == "PLT001501"
    assert data.trials[0].trial_id == "TRL0011"
    result = inject_anomalies(data, pending.config.anomalies)
    assert result == inject_anomalies(data, pending.config.anomalies)
    assert len(result.dataset.observations) == 1212
    assert pending.identifiers.stop.observation == 7201
    assert len(result.manifest) == 24
    staged = serialize_dataset(result.dataset, tmp_path / "stage", 1000)
    indices = [
        i
        for part in staged.files
        if part.entity == "observations"
        for i in part.source_indices
    ]
    assert sorted(indices) == list(range(1212))
    for event in result.manifest:
        row = result.dataset.observations[event.output_row_index]
        assert row["observation_id"] == event.source_record_id
        if event.anomaly_type == "broken_reference":
            assert row["plot_id"] == "PLT900000"
        else:
            assert row == result.dataset.observations[event.source_row_index]


def test_reject_incompatible_inputs(reservation, tmp_path):
    pending, refs = reservation
    with pytest.raises(StateError, match="snapshot"):
        generate_reserved_dataset(pending, replace(refs, locations=()))
    data = generate_reserved_dataset(pending, refs)
    with pytest.raises(ValueError, match="locations"):
        inject_anomalies(data, AnomalyConfig(enabled=True, invalid_category=0.01))
    with pytest.raises(ValueError, match="mode"):
        to_source_records(data, mode="initial")
    source = to_source_records(data)
    for invalid in (
        replace(source, trials=()),
        replace(source, crops=({},)),
        replace(source, mode="unknown"),
    ):
        with pytest.raises(ValueError):
            serialize_dataset(invalid, tmp_path / "stage", 1000)
    assert not (tmp_path / "stage").exists()


def test_stateless_generation_cannot_allocate_anomaly_ids():
    with pytest.raises(StateError, match="exhausted"):
        generate_dataset(GenerationConfig(trials=6000))
