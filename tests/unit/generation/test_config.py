from datetime import UTC, datetime, timedelta, timezone

import pytest

from lakehouse_lab.generation import GenerationConfig


@pytest.mark.parametrize(
    "field,value",
    [
        ("seed", True),
        ("seed", "42"),
        ("crops", 3),
        ("crops", 0),
        ("trials", -1),
        ("locations", 0),
        ("seasons", 0),
        ("first_season_year", 0),
        ("first_season_year", 9998),
        ("genotypes_per_crop", 0),
        ("genotypes_per_trial", 51),
        ("replications", 1.5),
        ("source_system", " "),
        ("source_system", r"\N"),
        ("mode", "incremental"),
        ("batch_id", "invalid"),
        ("generated_at", "yesterday"),
        ("generated_at", datetime(2025, 1, 1)),
        ("generated_at", datetime(2025, 1, 1, tzinfo=timezone(timedelta(hours=1)))),
        ("generated_at", datetime(2025, 1, 1, microsecond=1, tzinfo=UTC)),
    ],
)
def test_invalid_configuration(field, value):
    with pytest.raises(ValueError):
        GenerationConfig(**{field: value})
