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


@pytest.fixture
def inventory(tmp_path):
    """Produce a matching verified inventory for low-level transition tests."""
    from lakehouse_lab.generation import (
        generate_reserved_dataset,
        inject_anomalies,
        prepare_batch,
        publish_batch,
        serialize_dataset,
        verify_batch,
    )
    from lakehouse_lab.generation.reference_data import ReferenceData

    def build(request):
        refs = ReferenceData.from_config(request.config.generation)
        data = generate_reserved_dataset(request, refs)
        source = inject_anomalies(data, request.config.anomalies).dataset
        staged = serialize_dataset(
            source, tmp_path / "inventory-stage", request.config.rows_per_file
        )
        prepared = prepare_batch(staged)
        result = publish_batch(prepared.batch_directory, tmp_path)
        return verify_batch(result.manifest_path, tmp_path)

    return build
