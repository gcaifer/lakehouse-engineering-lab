"""Consumer-facing rows in contract order, before CSV encoding."""

from dataclasses import dataclass, fields
from datetime import UTC

from .models import GeneratedDataset

type SourceRecord = dict[str, str | None]
type Rows = tuple[SourceRecord, ...]


@dataclass(frozen=True, slots=True)
class SourceDataset:
    crops: Rows
    seasons: Rows
    locations: Rows
    genotypes: Rows
    trials: Rows
    plots: Rows
    traits: Rows
    observations: Rows


def to_source_records(dataset: GeneratedDataset) -> SourceDataset:
    """Copy clean records and append the three shared delivery columns."""
    metadata = {
        "source_system": dataset.source_system,
        "batch_id": str(dataset.batch_id),
        "generated_at": dataset.generated_at.astimezone(UTC)
        .isoformat()
        .replace("+00:00", "Z"),
    }

    def convert(record: object) -> SourceRecord:
        # The generator supplies ISO dates, integers and fixed-scale Decimals.
        row: SourceRecord = {
            f.name: str(getattr(record, f.name)) for f in fields(record)
        }
        row.update(metadata)
        return row

    return SourceDataset(
        **{
            entity.name: tuple(convert(row) for row in getattr(dataset, entity.name))
            for entity in fields(SourceDataset)
        }
    )
