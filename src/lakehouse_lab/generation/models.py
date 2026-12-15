"""Immutable source records in CSV contract order, before serialization."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from uuid import UUID

from lakehouse_lab.delivery.schema import Mode


@dataclass(frozen=True, slots=True)
class Crop:
    crop_id: str
    crop_name: str


@dataclass(frozen=True, slots=True)
class Season:
    season_id: str
    season_name: str
    start_date: date
    end_date: date


@dataclass(frozen=True, slots=True)
class Location:
    location_id: str
    location_name: str
    region: str


@dataclass(frozen=True, slots=True)
class Genotype:
    genotype_id: str
    crop_id: str
    genotype_name: str


@dataclass(frozen=True, slots=True)
class Trial:
    trial_id: str
    crop_id: str
    season_id: str
    location_id: str
    planting_date: date
    harvest_date: date


@dataclass(frozen=True, slots=True)
class Plot:
    plot_id: str
    trial_id: str
    genotype_id: str
    replication: int
    plot_number: int


@dataclass(frozen=True, slots=True)
class Trait:
    trait_id: str
    trait_name: str
    measurement_unit: str


@dataclass(frozen=True, slots=True)
class Observation:
    observation_id: str
    plot_id: str
    trait_id: str
    observation_date: date
    observed_value: Decimal


@dataclass(frozen=True, slots=True)
class GeneratedDataset:
    source_system: str
    batch_id: UUID
    generated_at: datetime
    crops: tuple[Crop, ...]
    seasons: tuple[Season, ...]
    locations: tuple[Location, ...]
    genotypes: tuple[Genotype, ...]
    trials: tuple[Trial, ...]
    plots: tuple[Plot, ...]
    traits: tuple[Trait, ...]
    observations: tuple[Observation, ...]
    mode: Mode = "initial"
