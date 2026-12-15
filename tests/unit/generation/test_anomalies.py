import random
from collections import Counter
from dataclasses import replace

import pytest

from lakehouse_lab.delivery.schema import COLUMNS
from lakehouse_lab.generation import (
    AnomalyConfig,
    GenerationConfig,
    generate_dataset,
    inject_anomalies,
    to_source_records,
)

DEMO = AnomalyConfig(
    enabled=True,
    missing_value=0.02,
    duplicate_record=0.01,
    invalid_identifier=0.005,
    invalid_category=0.2,
    invalid_data_type=0.01,
    invalid_date=0.005,
    invalid_trait_value=0.01,
    outlier=0.01,
    broken_reference=0.005,
)


@pytest.mark.parametrize(
    "settings",
    [
        AnomalyConfig(),
        AnomalyConfig(enabled=True),
        AnomalyConfig(missing_value=1),
        AnomalyConfig(enabled=True, invalid_category=0.005),
    ],
)
def test_no_injection(dataset, settings):
    result = inject_anomalies(dataset, settings)
    assert result.dataset == to_source_records(dataset)
    assert not result.manifest


@pytest.mark.parametrize(
    ("scenario", "field", "value", "action"),
    [
        ("missing_value", "observed_value", None, "quarantine"),
        ("invalid_category", "region", "UNKNOWN_REGION", "quarantine"),
        ("invalid_data_type", "observed_value", "abc", "quarantine"),
        ("invalid_date", "observation_date", "2025-02-30", "quarantine"),
        ("invalid_trait_value", "observed_value", "-25.00", "quarantine"),
        ("outlier", "observed_value", "500.00", "warning"),
        ("invalid_identifier", "observation_id", "INVALID", "quarantine"),
        ("broken_reference", "plot_id", "PLT", "quarantine"),
        ("duplicate_record", None, None, "deduplicate"),
    ],
)
def test_single_scenario(dataset, scenario, field, value, action):
    entity = "locations" if scenario == "invalid_category" else "observations"
    result = inject_anomalies(dataset, AnomalyConfig(enabled=True, **{scenario: 0.2}))
    before = getattr(to_source_records(dataset), entity)
    after = getattr(result.dataset, entity)
    assert len(result.manifest) == len(before) // 5
    assert len(after) == len(before) + (len(result.manifest) if field is None else 0)
    for event in result.manifest:
        assert event.entity_name == entity
        assert event.batch_id == dataset.batch_id
        assert event.anomaly_type == scenario
        assert event.column_name == field
        assert event.expected_action == action
        original = before[event.source_row_index]
        changed = after[event.output_row_index]
        key = "location_id" if entity == "locations" else "observation_id"
        assert event.source_record_id == original[key]
        if field is None:
            assert event.output_row_index >= len(before)
            assert original == changed == after[event.source_row_index]
            assert changed is not after[event.source_row_index]
            assert event.original_value is event.injected_value is None
            continue
        assert event.output_row_index == event.source_row_index
        assert original[field] == event.original_value
        assert changed == original | {field: event.injected_value}
        if scenario == "invalid_identifier":
            assert changed[field].startswith("INVALID-")
        elif scenario == "broken_reference":
            assert changed[field].startswith("PLT") and changed[field][3:].isdigit()
            assert changed[field] not in {p.plot_id for p in dataset.plots}
        else:
            assert changed[field] == value
        if scenario in ("invalid_trait_value", "outlier"):
            assert changed["trait_id"] == "TRT003"


def test_default_demo_counts_and_isolation():
    clean = generate_dataset(GenerationConfig())
    before = to_source_records(clean)
    result = inject_anomalies(clean, DEMO)
    assert before == to_source_records(clean)
    assert Counter(e.anomaly_type for e in result.manifest) == {
        "missing_value": 120,
        "duplicate_record": 60,
        "invalid_identifier": 30,
        "invalid_category": 1,
        "invalid_data_type": 60,
        "invalid_date": 30,
        "invalid_trait_value": 60,
        "outlier": 60,
        "broken_reference": 30,
    }
    assert len({(e.entity_name, e.source_row_index) for e in result.manifest}) == 451
    assert len(result.dataset.observations) == 6060
    assert sum(len(getattr(result.dataset, entity)) for entity in COLUMNS) == 7683
    affected = {(e.entity_name, e.output_row_index) for e in result.manifest}
    for entity in COLUMNS:
        original = getattr(before, entity)
        for i, row in enumerate(getattr(result.dataset, entity)):
            assert row.keys() == original[0].keys()
            if (entity, i) not in affected:
                assert row == original[i]


def test_seed_replay_and_global_state(dataset, config):
    state = random.getstate()
    a = inject_anomalies(dataset, DEMO)
    assert inject_anomalies(dataset, DEMO) == a
    assert inject_anomalies(dataset, replace(DEMO, seed=99)).manifest != a.manifest
    assert random.getstate() == state
    assert generate_dataset(config) == dataset


def test_full_population_and_height_capacity(dataset):
    settings = AnomalyConfig(
        enabled=True,
        outlier=0.125,
        invalid_trait_value=0.125,
        duplicate_record=0.75,
        invalid_category=1,
    )
    events = inject_anomalies(dataset, settings).manifest
    assert len(events) == len(dataset.observations) + len(dataset.locations)
    assert len({(e.entity_name, e.source_row_index) for e in events}) == len(events)
    with pytest.raises(ValueError, match="height"):
        inject_anomalies(dataset, replace(settings, outlier=0.15, duplicate_record=0))


def test_one_plot_all_missing():
    clean = generate_dataset(
        GenerationConfig(trials=1, genotypes_per_trial=1, replications=1)
    )
    result = inject_anomalies(clean, AnomalyConfig(enabled=True, missing_value=1))
    assert len(result.manifest) == 4
    assert all(row["observed_value"] is None for row in result.dataset.observations)
