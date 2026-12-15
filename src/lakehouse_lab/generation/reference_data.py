"""Synthetic reference records shared by all trials in a delivery."""

from dataclasses import dataclass
from datetime import date
from random import Random

from .config import GenerationConfig
from .models import Crop, Genotype, Location, Season, Trait

CROPS = (Crop("CRP001", "Soybean"), Crop("CRP002", "Maize"))
TRAITS = (
    Trait("TRT001", "Grain yield", "kg/ha"),
    Trait("TRT002", "Grain moisture", "%"),
    Trait("TRT003", "Plant height", "cm"),
    Trait("TRT004", "Days to flowering", "days"),
)


def generate_seasons(config: GenerationConfig) -> tuple[Season, ...]:
    return tuple(
        Season(
            f"SEA{i:03}",
            f"{year:04}/{year + 1:04}",
            date(year, 9, 1),
            date(year + 1, 8, 31),
        )
        for i, year in enumerate(
            range(config.first_season_year, config.first_season_year + config.seasons),
            1,
        )
    )


def generate_locations(count: int, rng: Random) -> tuple[Location, ...]:
    return tuple(
        Location(
            f"LOC{i:03}",
            f"Experimental Station {i:03}",
            rng.choice(("South", "Midwest", "Southeast")),
        )
        for i in range(1, count + 1)
    )


def generate_genotypes(crops: tuple[Crop, ...], count: int) -> tuple[Genotype, ...]:
    return tuple(
        Genotype(
            f"GEN{offset * count + i:04}",
            crop.crop_id,
            f"SYN-{crop.crop_name.upper()}-{i:04}",
        )
        for offset, crop in enumerate(crops)
        for i in range(1, count + 1)
    )


@dataclass(frozen=True, slots=True)
class ReferenceData:
    """Clean reference collections shared by generation and source initialization."""

    crops: tuple[Crop, ...]
    seasons: tuple[Season, ...]
    locations: tuple[Location, ...]
    genotypes: tuple[Genotype, ...]
    traits: tuple[Trait, ...]

    @classmethod
    def from_config(cls, config: GenerationConfig) -> "ReferenceData":
        crops = CROPS[: config.crops]
        return cls(
            crops,
            generate_seasons(config),
            generate_locations(config.locations, Random(f"{config.seed}:reference")),
            generate_genotypes(crops, config.genotypes_per_crop),
            TRAITS,
        )
