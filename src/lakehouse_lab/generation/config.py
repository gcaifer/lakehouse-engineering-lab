"""Inputs for one clean initial delivery."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID


@dataclass(frozen=True, slots=True)
class GenerationConfig:
    seed: int = 42
    crops: int = 2
    seasons: int = 2
    first_season_year: int = 2024
    locations: int = 5
    trials: int = 10
    genotypes_per_crop: int = 50
    genotypes_per_trial: int = 50
    replications: int = 3
    source_system: str = "synthetic_field_trials"
    batch_id: UUID | None = None
    generated_at: datetime | None = None
    mode: str = "initial"

    def __post_init__(self) -> None:
        if self.mode != "initial":
            raise ValueError("Only initial mode is supported")
        if type(self.seed) is not int:
            raise ValueError("seed must be an integer")
        for name in (
            "crops",
            "seasons",
            "first_season_year",
            "locations",
            "trials",
            "genotypes_per_crop",
            "genotypes_per_trial",
            "replications",
        ):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.crops > 2:
            raise ValueError("crops must be 1 or 2")
        if self.first_season_year + self.seasons > 9999:
            raise ValueError("The final season must end by year 9999")
        if self.genotypes_per_trial > self.genotypes_per_crop:
            raise ValueError("genotypes_per_trial exceeds genotypes_per_crop")
        if not isinstance(self.source_system, str) or self.source_system.strip() in (
            "",
            r"\N",
        ):
            raise ValueError("source_system must be a nonempty, non-null name")
        if self.batch_id is not None and not isinstance(self.batch_id, UUID):
            raise ValueError("batch_id must be a UUID")
        if self.generated_at is not None and (
            not isinstance(self.generated_at, datetime)
            or self.generated_at.utcoffset() != timedelta(0)
            or self.generated_at.microsecond
        ):
            raise ValueError("generated_at must be a UTC datetime at second precision")
