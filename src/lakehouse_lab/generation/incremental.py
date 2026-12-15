"""Generate a reserved batch without reading or advancing source state."""

from dataclasses import replace

from .generator import _generate
from .models import GeneratedDataset
from .reference_data import ReferenceData
from .state import PendingRequest, validate_references


def generate_reserved_dataset(
    pending: PendingRequest, references: ReferenceData
) -> GeneratedDataset:
    """Replay the clean records using the snapshot loaded with this request."""
    validate_references(pending.config, references)
    config = replace(
        pending.config.generation,
        batch_id=pending.batch_id,
        generated_at=pending.generated_at,
    )
    return _generate(config, references, pending.identifiers.start, pending.config.mode)
