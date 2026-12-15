from dataclasses import FrozenInstanceError
from datetime import timedelta

import pytest


def test_reference_keys(dataset):
    crops = {c.crop_id for c in dataset.crops}
    assert crops == {"CRP001", "CRP002"}
    assert all(g.crop_id in crops for g in dataset.genotypes)
    assert len({(g.crop_id, g.genotype_name) for g in dataset.genotypes}) == len(
        dataset.genotypes
    )
    assert {s.region for s in dataset.locations} <= {"South", "Midwest", "Southeast"}
    for rows, attr in [
        (dataset.crops, "crop_name"),
        (dataset.locations, "location_name"),
        (dataset.seasons, "season_name"),
        (dataset.traits, "trait_name"),
    ]:
        assert len({getattr(row, attr) for row in rows}) == len(rows)
    assert [(t.trait_name, t.measurement_unit) for t in dataset.traits] == [
        ("Grain yield", "kg/ha"),
        ("Grain moisture", "%"),
        ("Plant height", "cm"),
        ("Days to flowering", "days"),
    ]


def test_seasons(dataset, config):
    previous = None
    for year, season in enumerate(dataset.seasons, config.first_season_year):
        assert season.start_date.year == year
        assert season.start_date < season.end_date
        if previous:
            assert season.start_date == previous + timedelta(days=1)
        previous = season.end_date


def test_records_are_frozen(dataset):
    with pytest.raises(FrozenInstanceError):
        dataset.crops[0].crop_name = "changed"
