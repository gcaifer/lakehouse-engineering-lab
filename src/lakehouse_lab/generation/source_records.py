"""Consumer-facing rows in contract order, before CSV encoding."""

from dataclasses import dataclass, fields
from datetime import UTC

from lakehouse_lab.delivery.schema import COLUMNS, Mode, entities_for_mode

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
    mode: Mode = "initial"


def to_source_records(
    dataset: GeneratedDataset, *, mode: Mode | None = None
) -> SourceDataset:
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

    if mode is not None and mode != dataset.mode:
        raise ValueError("Source mode differs from generated dataset")
    entities = entities_for_mode(dataset.mode)
    return SourceDataset(
        mode=dataset.mode,
        **{
            name: tuple(convert(row) for row in getattr(dataset, name))
            if name in entities
            else ()
            for name in COLUMNS
        },
    )
