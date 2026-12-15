import random
from dataclasses import fields, replace
from datetime import UTC, timedelta
from uuid import UUID

from lakehouse_lab.generation import GenerationConfig, generate_dataset


def test_default_volume_and_identifiers():
    data = generate_dataset(GenerationConfig())
    expected = [
        (data.crops, "CRP", 3, 2),
        (data.seasons, "SEA", 3, 2),
        (data.locations, "LOC", 3, 5),
        (data.genotypes, "GEN", 4, 100),
        (data.trials, "TRL", 4, 10),
        (data.plots, "PLT", 6, 1500),
        (data.traits, "TRT", 3, 4),
        (data.observations, "OBS", 6, 6000),
    ]
    for rows, prefix, width, count in expected:
        assert len(rows) == count
        for i, row in enumerate(rows, 1):
            assert getattr(row, fields(row)[0].name) == f"{prefix}{i:0{width}d}"
    assert sum(len(rows) for rows, *_ in expected) == 7623


def test_exact_replay_and_rng_isolation(config, dataset):
    state = random.getstate()
    assert generate_dataset(config) == dataset
    assert random.getstate() == state
    other = generate_dataset(replace(config, seed=config.seed + 1))
    assert [o.observed_value for o in other.observations] != [
        o.observed_value for o in dataset.observations
    ]


def test_delivery_identity_is_independent(config, dataset):
    changes = dict(
        batch_id=UUID(int=2), generated_at=config.generated_at + timedelta(days=1)
    )
    assert generate_dataset(replace(config, **changes)) == replace(dataset, **changes)


def test_single_plot_and_fresh_metadata():
    config = GenerationConfig(
        crops=1,
        locations=1,
        seasons=1,
        trials=1,
        genotypes_per_crop=1,
        genotypes_per_trial=1,
        replications=1,
        first_season_year=2020,
    )
    data = generate_dataset(config)
    assert data.seasons[0].start_date.year == 2020
    assert len(data.plots) == 1 and len(data.observations) == 4
    assert data.batch_id.version == 4
    assert data.batch_id != generate_dataset(config).batch_id
    assert data.generated_at.tzinfo == UTC and data.generated_at.microsecond == 0
