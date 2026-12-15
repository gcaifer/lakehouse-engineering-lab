"""Assemble an initial delivery without storage or platform dependencies."""

from datetime import UTC, datetime
from random import Random
from uuid import uuid4

from .config import GenerationConfig
from .models import GeneratedDataset
from .observations import generate_observations
from .reference_data import ReferenceData
from .trials import generate_plots, generate_trials


def generate_dataset(config: GenerationConfig) -> GeneratedDataset:
    """Generate clean records. Fix both metadata fields for exact batch replay."""

    def stream(stage: str) -> Random:
        # Python's string seeding is stable across processes, unlike hash().
        return Random(f"{config.seed}:{stage}")

    refs = ReferenceData.from_config(config)
    trials = tuple(
        generate_trials(
            config.trials, refs.crops, refs.seasons, refs.locations, stream("trials")
        )
    )
    plots = tuple(generate_plots(config, trials, refs.genotypes, stream("plots")))
    return GeneratedDataset(
        source_system=config.source_system,
        batch_id=config.batch_id or uuid4(),
        generated_at=config.generated_at or datetime.now(UTC).replace(microsecond=0),
        crops=refs.crops,
        seasons=refs.seasons,
        locations=refs.locations,
        genotypes=refs.genotypes,
        trials=trials,
        plots=plots,
        traits=refs.traits,
        observations=tuple(
            generate_observations(trials, plots, stream("observations"))
        ),
    )
