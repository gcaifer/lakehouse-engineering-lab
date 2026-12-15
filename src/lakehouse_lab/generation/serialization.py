"""Deterministic local CSV staging for initial batches under contract v1.0.0."""

import csv
from dataclasses import dataclass
from datetime import datetime
from io import StringIO
from pathlib import Path
from uuid import UUID

from .source_records import Rows, SourceDataset

_METADATA = ("source_system", "batch_id", "generated_at")
_COLUMNS = {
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
_NULL = r"\N"


@dataclass(frozen=True, slots=True)
class StagedFile:
    """Each position in source_indices identifies the corresponding input row."""

    entity: str
    path: Path
    source_indices: tuple[int, ...]

    @property
    def record_count(self) -> int:
        return len(self.source_indices)


@dataclass(frozen=True, slots=True)
class SerializationResult:
    batch_directory: Path
    files: tuple[StagedFile, ...]

    @property
    def record_count(self) -> int:
        return sum(part.record_count for part in self.files)


def _validate(source: SourceDataset, limit: int) -> tuple[str, str]:
    """Check the whole delivery before reserving any filesystem paths."""
    if type(limit) is not int or limit < 1:
        raise ValueError("rows_per_file must be a positive integer")
    metadata = None
    for entity, columns in _COLUMNS.items():
        rows = getattr(source, entity)
        if not rows:
            raise ValueError(f"Initial batch requires nonempty {entity}")
        if len(rows) > 9999 * limit:
            raise ValueError(f"{entity} requires more than 9999 files")
        expected = set(columns + _METADATA)
        for index, row in enumerate(rows):
            if row.keys() != expected:
                raise ValueError(f"{entity}[{index}] has missing or unexpected columns")
            for key, value in row.items():
                if value is not None and (not isinstance(value, str) or value == _NULL):
                    raise ValueError(
                        f"Invalid source representation for {entity}[{index}].{key}"
                    )
            current = tuple(row[key] for key in _METADATA)
            if metadata is None:
                if not all(value and value.strip() for value in current):
                    raise ValueError("Missing batch metadata")
                metadata = current
            elif current != metadata:
                raise ValueError(f"Inconsistent batch metadata in {entity}[{index}]")

    _, batch_id, generated_at = metadata
    if str(UUID(batch_id)) != batch_id:
        raise ValueError("Expected a canonical lowercase batch_id")
    timestamp = datetime.fromisoformat(generated_at)
    if (
        not generated_at.endswith("Z")
        or timestamp.isoformat(timespec="seconds") != generated_at[:-1] + "+00:00"
    ):
        raise ValueError("Expected generated_at in UTC at second precision")
    return batch_id, generated_at.replace("-", "").replace(":", "")


def _sorted_indices(rows: Rows, primary_key: str) -> list[int]:
    """Keep input order for equal keys, with nulls before text."""

    def sort_key(index: int) -> tuple[bool, str]:
        value = rows[index][primary_key]
        return value is not None, value or ""

    return sorted(range(len(rows)), key=sort_key)


def _write_part(part: StagedFile, rows: Rows, columns: tuple[str, ...]) -> None:
    # CRLF makes csv quote fields containing either CR or LF. Replace only
    # the record terminator so embedded line breaks survive byte for byte.
    with part.path.open("x", encoding="utf-8", newline="") as output:
        output.write(",".join(columns) + "\n")
        buffer = StringIO(newline="")
        writer = csv.writer(buffer, lineterminator="\r\n")
        for index in part.source_indices:
            row = rows[index]
            buffer.seek(0)
            buffer.truncate()
            writer.writerow(_NULL if row[key] is None else row[key] for key in columns)
            output.write(buffer.getvalue()[:-2] + "\n")


def serialize_dataset(
    source: SourceDataset, output_directory: str | Path, rows_per_file: int = 10_000
) -> SerializationResult:
    """Stage one complete initial dataset in a fresh batch directory.

    The caller supplies the staging root. Existing batch directories are
    refused, including incomplete attempts left by filesystem errors.
    """
    batch_id, timestamp = _validate(source, rows_per_file)
    directory = Path(output_directory) / batch_id
    directory.mkdir(parents=True, exist_ok=False)
    files = []
    for entity, columns in _COLUMNS.items():
        rows = getattr(source, entity)
        order = _sorted_indices(rows, columns[0])
        folder = directory / entity
        folder.mkdir()
        for sequence, start in enumerate(range(0, len(rows), rows_per_file), 1):
            name = f"{entity}_{timestamp}_{batch_id}_{sequence:04}.csv"
            part = StagedFile(
                entity, folder / name, tuple(order[start : start + rows_per_file])
            )
            _write_part(part, rows, columns + _METADATA)
            files.append(part)
    return SerializationResult(directory, tuple(files))
