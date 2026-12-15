"""Read-only checks shared by source publication and independent consumers."""

import csv
from collections.abc import Iterator
from hashlib import file_digest
from pathlib import Path

from .manifest import BatchManifest, FileEntry, FileIntegrityError, read_manifest
from .schema import COLUMNS, METADATA


def calculate_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def checked_path(root: Path, relative: str) -> Path:
    """Refuse redirection below the caller's trusted root."""
    path = root
    for part in Path(relative).parts:
        if part in ("..", "/"):
            raise FileIntegrityError("Invalid delivery path")
        path = path / part
        if path.is_symlink():
            raise FileIntegrityError(f"Symlink in delivery path: {path}")
    return path


def _records(path: Path) -> Iterator[list[str]]:
    """Check LF at record boundaries while preserving embedded CR and LF."""
    with path.open(encoding="utf-8", newline="") as stream:
        line = ""

        def lines() -> Iterator[str]:
            nonlocal line
            for physical_line in stream:
                line = physical_line
                yield line

        for row in csv.reader(lines(), strict=True):
            if not line.endswith("\n") or line.endswith("\r\n"):
                raise FileIntegrityError(f"Expected LF record terminator: {path}")
            yield row


def verify_file(path: Path, entry: FileEntry, manifest: BatchManifest) -> None:
    """Check delivery structure without interpreting business values."""
    if not path.is_file() or calculate_sha256(path) != entry.sha256:
        raise FileIntegrityError(f"Missing file or checksum mismatch: {path}")
    columns = COLUMNS[entry.entity] + METADATA
    metadata = [manifest.source_system, manifest.batch_id, manifest.generated_at]
    count = 0
    try:
        reader = _records(path)
        if next(reader, None) != list(columns):
            raise FileIntegrityError(f"Unexpected CSV header: {path}")
        for count, row in enumerate(reader, 1):
            if len(row) != len(columns) or row[-len(metadata) :] != metadata:
                raise FileIntegrityError(
                    f"Invalid structure or metadata: {path} record {count}"
                )
    except (UnicodeError, csv.Error) as exc:
        raise FileIntegrityError(f"Invalid UTF-8 CSV: {path}") from exc
    if count != entry.record_count:
        raise FileIntegrityError(f"Record count mismatch: {path}")


def verify_batch(manifest_path: str | Path, output_root: str | Path) -> BatchManifest:
    """Verify only the completion signal and referenced published parts."""
    root = Path(output_root).absolute()
    path = Path(manifest_path).absolute()
    if path.parent != checked_path(root, "control"):
        raise FileIntegrityError("Manifest must be in the control directory")
    manifest = read_manifest(path)
    if path.name != f"{manifest.batch_id}.json":
        raise FileIntegrityError("Completion filename does not match batch_id")
    for entry in manifest.files:
        verify_file(checked_path(root, entry.path), entry, manifest)
    return manifest
