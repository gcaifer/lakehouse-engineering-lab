"""Assemble a clean delivery without storage or platform dependencies."""

from datetime import UTC, datetime
from random import Random
from uuid import uuid4

from lakehouse_lab.delivery.schema import Mode

from .config import GenerationConfig
from .models import GeneratedDataset
from .observations import generate_observations
from .reference_data import ReferenceData
from .state import NextIdentifiers, Reservation
from .trials import generate_plots, generate_trials


def generate_dataset(config: GenerationConfig) -> GeneratedDataset:
    """Generate clean records. Fix both metadata fields for exact batch replay."""

    start = NextIdentifiers()
    Reservation.allocate(start, config)
    return _generate(config, ReferenceData.from_config(config), start, "initial")


def _generate(
    config: GenerationConfig, refs: ReferenceData, start: NextIdentifiers, mode: Mode
) -> GeneratedDataset:
    def stream(stage: str, first: int) -> Random:
        # Python's string seeding is stable across processes, unlike hash().
        suffix = "" if mode == "initial" else f":{first}"
        return Random(f"{config.seed}:{stage}{suffix}")

    trials = tuple(
        generate_trials(
            config.trials,
            refs.crops,
            refs.seasons,
            refs.locations,
            stream("trials", start.trial),
            start_id=start.trial,
        )
    )
    plots = tuple(
        generate_plots(
            config,
            trials,
            refs.genotypes,
            stream("plots", start.plot),
            start_id=start.plot,
        )
    )
    return GeneratedDataset(
        mode=mode,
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
            generate_observations(
                trials,
                plots,
                stream("observations", start.observation),
                start_id=start.observation,
            )
        ),
    )
