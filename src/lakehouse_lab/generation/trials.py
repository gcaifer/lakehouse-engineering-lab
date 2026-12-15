"""Trial calendars and randomized allocation within replications."""

from collections import defaultdict
from collections.abc import Iterator
from datetime import timedelta
from random import Random

from .config import GenerationConfig
from .models import Crop, Genotype, Location, Plot, Season, Trial


def generate_trials(
    count: int,
    crops: tuple[Crop, ...],
    seasons: tuple[Season, ...],
    locations: tuple[Location, ...],
    rng: Random,
    *,
    start_id: int = 1,
) -> Iterator[Trial]:
    for i in range(start_id, start_id + count):
        season = rng.choice(seasons)
        planting = season.start_date + timedelta(days=rng.randint(0, 90))
        # Even the shortest trial accommodates 90 days to flowering.
        harvest = planting + timedelta(days=rng.randint(110, 160))
        yield Trial(
            f"TRL{i:04}",
            rng.choice(crops).crop_id,
            season.season_id,
            rng.choice(locations).location_id,
            planting,
            harvest,
        )


def generate_plots(
    config: GenerationConfig,
    trials: tuple[Trial, ...],
    genotypes: tuple[Genotype, ...],
    rng: Random,
    *,
    start_id: int = 1,
) -> Iterator[Plot]:
    by_crop: dict[str, list[str]] = defaultdict(list)
    for genotype in genotypes:
        by_crop[genotype.crop_id].append(genotype.genotype_id)

    sequence = start_id - 1
    for trial in trials:
        entries = rng.sample(by_crop[trial.crop_id], config.genotypes_per_trial)
        number = 0
        for replication in range(1, config.replications + 1):
            rng.shuffle(entries)
            for entry in entries:
                number += 1
                sequence += 1
                yield Plot(
                    f"PLT{sequence:06}", trial.trial_id, entry, replication, number
                )
