"""Assemble an initial delivery without storage or platform dependencies."""

from datetime import UTC, datetime
from random import Random
from uuid import uuid4

from .config import GenerationConfig
from .models import GeneratedDataset
from .observations import generate_observations
from .reference_data import (
    CROPS,
    TRAITS,
    generate_genotypes,
    generate_locations,
    generate_seasons,
)
from .trials import generate_plots, generate_trials


def generate_dataset(config: GenerationConfig) -> GeneratedDataset:
    """Generate clean records. Fix both metadata fields for exact batch replay."""

    def stream(stage: str) -> Random:
        # Python's string seeding is stable across processes, unlike hash().
        return Random(f"{config.seed}:{stage}")

    crops = CROPS[: config.crops]
    seasons = generate_seasons(config)
    locations = generate_locations(config.locations, stream("reference"))
    genotypes = generate_genotypes(crops, config.genotypes_per_crop)
    trials = tuple(
        generate_trials(config.trials, crops, seasons, locations, stream("trials"))
    )
    plots = tuple(generate_plots(config, trials, genotypes, stream("plots")))
    return GeneratedDataset(
        source_system=config.source_system,
        batch_id=config.batch_id or uuid4(),
        generated_at=config.generated_at or datetime.now(UTC).replace(microsecond=0),
        crops=crops,
        seasons=seasons,
        locations=locations,
        genotypes=genotypes,
        trials=trials,
        plots=plots,
        traits=TRAITS,
        observations=tuple(
            generate_observations(trials, plots, stream("observations"))
        ),
    )
