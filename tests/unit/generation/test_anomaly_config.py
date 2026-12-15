from decimal import Decimal

import pytest

from lakehouse_lab.generation import AnomalyConfig


@pytest.mark.parametrize(
    "rate",
    [
        -0.1,
        1.1,
        "0.5",
        True,
        None,
        float("inf"),
        float("-inf"),
        float("nan"),
        Decimal("sNaN"),
    ],
)
def test_reject_invalid_rates(rate):
    with pytest.raises(ValueError, match="missing_value"):
        AnomalyConfig(missing_value=rate)


@pytest.mark.parametrize(
    "params",
    [
        {"seed": True},
        {"seed": 1.0},
        {"enabled": 1},
        {
            "invalid_identifier": 0.5,
            "duplicate_record": Decimal("0.50000000000000000000000000001"),
        },
    ],
)
def test_reject_invalid_config(params):
    with pytest.raises(ValueError):
        AnomalyConfig(**params)


def test_decimal_floor_and_separate_populations():
    config = AnomalyConfig(
        enabled=True,
        missing_value=0.29,
        duplicate_record=Decimal("0.71"),
        invalid_category=1,
    )
    assert config.count("missing_value", 100) == 29
    assert config.count("duplicate_record", 100) == 71
    assert config.count("invalid_category", 5) == 5
    assert config.count("missing_value", 3) == 0
