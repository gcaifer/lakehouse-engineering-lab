"""Simulation bounds for engineering exercises, not agronomic thresholds."""

from collections.abc import Iterator
from datetime import timedelta
from decimal import Decimal
from random import Random

from .models import Observation, Plot, Trial

# Yield, moisture, height and whole days to flowering, in contract order.
_BOUNDS = {
    "CRP001": ((2000, 5500), (10, 20), (60, 140), (30, 75)),
    "CRP002": ((4000, 14000), (12, 30), (150, 350), (45, 90)),
}


def _measurement(bounds: tuple[int, int], rng: Random) -> Decimal:
    low, high = bounds
    return Decimal(f"{rng.triangular(low, high):.2f}")


def generate_observations(
    trials: tuple[Trial, ...],
    plots: tuple[Plot, ...],
    rng: Random,
    *,
    start_id: int = 1,
) -> Iterator[Observation]:
    by_id = {trial.trial_id: trial for trial in trials}
    sequence = start_id - 1
    for plot in plots:
        trial = by_id[plot.trial_id]
        grain, moisture, height, flowering = _BOUNDS[trial.crop_id]
        duration = (trial.harvest_date - trial.planting_date).days
        height_date = trial.planting_date + timedelta(days=rng.randrange(1, duration))
        days = rng.randint(*flowering)
        flowering_date = trial.planting_date + timedelta(days=days)
        for trait_id, observed_on, value in (
            ("TRT001", trial.harvest_date, _measurement(grain, rng)),
            ("TRT002", trial.harvest_date, _measurement(moisture, rng)),
            ("TRT003", height_date, _measurement(height, rng)),
            ("TRT004", flowering_date, Decimal(f"{days}.00")),
        ):
            sequence += 1
            yield Observation(
                f"OBS{sequence:06}", plot.plot_id, trait_id, observed_on, value
            )
