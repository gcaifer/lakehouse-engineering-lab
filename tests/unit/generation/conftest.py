from datetime import UTC, datetime
from uuid import UUID

import pytest

from lakehouse_lab.generation import (
    GeneratedDataset,
    GenerationConfig,
    generate_dataset,
)


@pytest.fixture(scope="session")
def config() -> GenerationConfig:
    return GenerationConfig(
        genotypes_per_crop=6,
        genotypes_per_trial=4,
        replications=2,
        batch_id=UUID(int=1),
        generated_at=datetime(2026, 12, 15, tzinfo=UTC),
    )


@pytest.fixture(scope="session")
def dataset(config: GenerationConfig) -> GeneratedDataset:
    return generate_dataset(config)
