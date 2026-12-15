"""Single-writer publication on a local filesystem supporting hard links."""

import csv
import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Literal

from lakehouse_lab.delivery import (
    BatchManifest,
    FileEntry,
    FileIntegrityError,
    ManifestValidationError,
    PublicationConflictError,
    read_manifest,
    verify_batch,
)
from lakehouse_lab.delivery.schema import COLUMNS
from lakehouse_lab.delivery.validation import (
    calculate_sha256,
    checked_path,
    verify_file,
)

from .serialization import SerializationResult


@dataclass(frozen=True, slots=True)
class PreparedBatch:
    batch_directory: Path
    manifest: BatchManifest


@dataclass(frozen=True, slots=True)
class PublicationResult:
    status: Literal["published", "resumed", "already_published"]
    batch_id: str
    files_published: int
    files_reused: int
    record_count: int
    manifest_path: Path


def _install(
    destination: Path,
    content: bytes | Path,
    digest: str | None = None,
    *,
    work_dir: Path | None = None,
) -> None:
    """Make a complete independent inode visible without replacing any name."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        dir=work_dir or destination.parent, prefix=".pending-", delete_on_close=False
    ) as temp:
        if isinstance(content, bytes):
            temp.write(content)
        else:
            with content.open("rb") as source:
                shutil.copyfileobj(source, temp)
        temp.close()
        if digest is not None and calculate_sha256(Path(temp.name)) != digest:
            raise FileIntegrityError(f"Copy checksum mismatch: {destination}")
        try:
            os.link(temp.name, destination)
        except FileExistsError as exc:
            raise PublicationConflictError(
                f"Destination already exists: {destination}"
            ) from exc


def _staged_path(directory: Path, entry: FileEntry) -> Path:
    return checked_path(directory, f"{entry.entity}/{Path(entry.path).name}")


def _verify_staging(directory: Path, manifest: BatchManifest) -> None:
    if directory.is_symlink() or directory.name != manifest.batch_id:
        raise ManifestValidationError("Unexpected staging directory")
    for entry in manifest.files:
        verify_file(_staged_path(directory, entry), entry, manifest)


def _metadata(path: Path) -> tuple[str, str, str]:
    try:
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.reader(stream, strict=True)
            next(reader)
            source, batch_id, stamp = next(reader)[-3:]
            return source, batch_id, stamp
    except (StopIteration, ValueError, csv.Error) as exc:
        raise FileIntegrityError("Cannot read staged batch metadata") from exc


def prepare_batch(staged: SerializationResult) -> PreparedBatch:
    """Persist the serializer's inventory only after every staged part validates."""
    directory = staged.batch_directory
    if directory.is_symlink() or not staged.files:
        raise ManifestValidationError("Invalid staging directory or empty inventory")
    entries = []
    for part in staged.files:
        if part.entity not in COLUMNS or part.path != checked_path(
            directory, f"{part.entity}/{part.path.name}"
        ):
            raise ManifestValidationError("Unexpected staged file path")
        if not part.path.is_file():
            raise FileIntegrityError(f"Missing staged file: {part.path}")
        entries.append(
            FileEntry(
                part.entity,
                f"published/{directory.name}/{part.entity}/{part.path.name}",
                part.record_count,
                calculate_sha256(part.path),
            )
        )
    source, batch_id, stamp = _metadata(staged.files[0].path)
    manifest = BatchManifest(
        "1.0.0",
        batch_id,
        source,
        stamp,
        staged.mode,
        tuple(sorted(entries, key=lambda e: e.path)),
    )
    _verify_staging(directory, manifest)
    path = directory / "manifest.json"
    if path.exists():
        if read_manifest(path) != manifest:
            raise PublicationConflictError(
                "Staged inventory already exists and differs"
            )
    else:
        _install(path, manifest.to_bytes())
    return PreparedBatch(directory, manifest)


def publish_batch(
    batch_directory: str | Path, output_root: str | Path
) -> PublicationResult:
    """Resume from a prepared directory. Commit the completion signal last."""
    directory = Path(batch_directory)
    root = Path(output_root)
    manifest = read_manifest(directory / "manifest.json")
    _verify_staging(directory, manifest)
    control = checked_path(root, f"control/{manifest.batch_id}.json")
    if control.exists():
        completed = verify_batch(control, root)
        if completed != manifest:
            raise PublicationConflictError("Completed batch differs from request")
        return PublicationResult(
            "already_published",
            manifest.batch_id,
            0,
            len(manifest.files),
            manifest.record_count,
            control,
        )

    # Refuse a different partial layout before installing any new parts.
    published = checked_path(root, f"published/{manifest.batch_id}")
    expected = {root / entry.path for entry in manifest.files}
    if any(path not in expected for path in published.rglob("*.csv")):
        raise PublicationConflictError("Unexpected CSV in incomplete delivery")

    pending = []
    for entry in manifest.files:
        target = checked_path(root, entry.path)
        if target.exists():
            if not target.is_file() or calculate_sha256(target) != entry.sha256:
                raise PublicationConflictError(
                    f"Conflicting partial delivery: {target}"
                )
        else:
            pending.append((entry, target))

    for entry, target in pending:
        _install(target, _staged_path(directory, entry), entry.sha256)
    for entry in manifest.files:
        verify_file(checked_path(root, entry.path), entry, manifest)
    # Keep temporary names out of the future trigger's control directory.
    _install(control, manifest.to_bytes(), work_dir=root)
    reused = len(manifest.files) - len(pending)
    return PublicationResult(
        "resumed" if reused else "published",
        manifest.batch_id,
        len(pending),
        reused,
        manifest.record_count,
        control,
    )
