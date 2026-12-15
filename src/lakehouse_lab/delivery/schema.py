"""Field trial CSV contract v1.0.0 in wire order."""

from typing import Literal

type Mode = Literal["initial", "incremental"]

METADATA = ("source_system", "batch_id", "generated_at")
COLUMNS = {
    "crops": ("crop_id", "crop_name"),
    "seasons": ("season_id", "season_name", "start_date", "end_date"),
    "locations": ("location_id", "location_name", "region"),
    "genotypes": ("genotype_id", "crop_id", "genotype_name"),
    "trials": (
        "trial_id",
        "crop_id",
        "season_id",
        "location_id",
        "planting_date",
        "harvest_date",
    ),
    "plots": ("plot_id", "trial_id", "genotype_id", "replication", "plot_number"),
    "traits": ("trait_id", "trait_name", "measurement_unit"),
    "observations": (
        "observation_id",
        "plot_id",
        "trait_id",
        "observation_date",
        "observed_value",
    ),
}

INITIAL_ENTITIES = tuple(COLUMNS)
INCREMENTAL_ENTITIES = ("trials", "plots", "observations")


def entities_for_mode(mode: Mode) -> tuple[str, ...]:
    if mode == "initial":
        return INITIAL_ENTITIES
    if mode == "incremental":
        return INCREMENTAL_ENTITIES
    raise ValueError("Unsupported delivery mode")
