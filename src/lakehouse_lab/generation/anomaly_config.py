"""Exact rate validation and allocation for synthetic defects."""

from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction

type Rate = int | float | Decimal

# Reserve the limited height observations before selecting unrestricted rows.
HEIGHT_SCENARIOS = ("invalid_trait_value", "outlier")
OBSERVATION_SCENARIOS = HEIGHT_SCENARIOS + (
    "missing_value",
    "duplicate_record",
    "invalid_identifier",
    "invalid_data_type",
    "invalid_date",
    "broken_reference",
)


@dataclass(frozen=True, slots=True)
class AnomalyConfig:
    """Fractions of the original entity size, including for trait-specific rules."""

    enabled: bool = False
    seed: int = 42
    missing_value: Rate = 0
    duplicate_record: Rate = 0
    invalid_identifier: Rate = 0
    invalid_category: Rate = 0
    invalid_data_type: Rate = 0
    invalid_date: Rate = 0
    invalid_trait_value: Rate = 0
    outlier: Rate = 0
    broken_reference: Rate = 0

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool or type(self.seed) is not int:
            raise ValueError("enabled must be a boolean and seed must be an integer")
        for name in (*OBSERVATION_SCENARIOS, "invalid_category"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int | float | Decimal):
                raise ValueError(f"{name} requires a numeric rate")
            decimal = Decimal(str(value))
            if not decimal.is_finite() or not 0 <= decimal <= 1:
                raise ValueError(f"{name} must be finite and between 0 and 1")
        if sum(self._rate(name) for name in OBSERVATION_SCENARIOS) > 1:
            raise ValueError("Combined observation rates must not exceed 1")

    def _rate(self, name: str) -> Fraction:
        # Use decimal spelling so 0.29 * 100 floors to 29, even for float inputs.
        return Fraction(str(getattr(self, name)))

    def count(self, name: str, population: int) -> int:
        """Floor the requested fraction without rounding the product."""
        return int(self._rate(name) * population) if self.enabled else 0
