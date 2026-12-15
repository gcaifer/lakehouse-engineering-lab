"""Canonical, producer-independent delivery inventory for CSV batches."""

import json
import re
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from uuid import UUID

from .schema import COLUMNS, Mode, entities_for_mode


class DeliveryError(Exception):
    """Base class for delivery protocol errors."""


class ManifestValidationError(DeliveryError):
    """Invalid or unsupported inventory."""


class FileIntegrityError(DeliveryError):
    """A delivery artifact is missing or differs from its inventory."""


class PublicationConflictError(DeliveryError):
    """The requested identity is already associated with different content."""


@dataclass(frozen=True, slots=True)
class FileEntry:
    entity: str
    path: str
    record_count: int
    sha256: str

    def __post_init__(self) -> None:
        if not isinstance(self.entity, str) or self.entity not in COLUMNS:
            raise ManifestValidationError("Unknown entity")
        if not isinstance(self.path, str):
            raise ManifestValidationError("Expected a relative file path")
        if type(self.record_count) is not int or self.record_count < 0:
            raise ManifestValidationError("Invalid record_count")
        if not isinstance(self.sha256, str) or not re.fullmatch(
            "[0-9a-f]{64}", self.sha256
        ):
            raise ManifestValidationError("Invalid SHA-256 digest")


@dataclass(frozen=True, slots=True)
class BatchManifest:
    schema_version: str
    batch_id: str
    source_system: str
    generated_at: str
    mode: Mode
    files: tuple[FileEntry, ...]

    def __post_init__(self) -> None:
        if self.schema_version != "1.0.0":
            raise ManifestValidationError("Unsupported schema version")
        if not isinstance(self.source_system, str) or self.source_system.strip() in (
            "",
            r"\N",
        ):
            raise ManifestValidationError("Invalid source_system")
        try:
            if (
                not isinstance(self.batch_id, str)
                or str(UUID(self.batch_id)) != self.batch_id
            ):
                raise ValueError
            stamp = datetime.strptime(self.generated_at, "%Y-%m-%dT%H:%M:%SZ")
            if stamp.isoformat() + "Z" != self.generated_at:
                raise ValueError
        except (ValueError, TypeError) as exc:
            raise ManifestValidationError("Invalid batch_id or generated_at") from exc

        compact = self.generated_at.replace("-", "").replace(":", "")
        counts = Counter()
        nonempty = set()
        for entry in sorted(self.files, key=lambda item: item.path):
            entity = entry.entity
            counts[entity] += 1
            if entry.record_count:
                nonempty.add(entity)
            name = f"{entity}_{compact}_{self.batch_id}_{counts[entity]:04}.csv"
            expected = f"published/{self.batch_id}/{entity}/{name}"
            if counts[entity] > 9999 or entry.path != expected:
                raise ManifestValidationError(
                    f"Expected unique contiguous path {expected}"
                )
        try:
            required = entities_for_mode(self.mode)
        except ValueError as exc:
            raise ManifestValidationError(str(exc)) from exc
        if counts.keys() != set(required) or nonempty != set(required):
            raise ManifestValidationError(f"Expected {self.mode} entities {required}")

    @property
    def record_count(self) -> int:
        return sum(entry.record_count for entry in self.files)

    def to_bytes(self) -> bytes:
        """Stable UTF-8 JSON without local paths or runtime timestamps."""
        return (
            json.dumps(asdict(self), sort_keys=True, ensure_ascii=False, indent=2)
            + "\n"
        ).encode()


def _unique_keys(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ManifestValidationError("Duplicate JSON key")
        result[key] = value
    return result


def read_manifest(path: Path) -> BatchManifest:
    """Reject duplicate keys, missing fields and extra fields at either level."""
    if path.is_symlink() or not path.is_file():
        raise ManifestValidationError(f"Expected manifest file at {path}")
    try:
        data = json.loads(
            path.read_text(encoding="utf-8"), object_pairs_hook=_unique_keys
        )
        if not isinstance(data, dict) or not isinstance(data.get("files"), list):
            raise ManifestValidationError("Expected manifest with files array")
        data["files"] = tuple(FileEntry(**item) for item in data["files"])
        return BatchManifest(**data)
    except (TypeError, ValueError) as exc:
        raise ManifestValidationError(f"Malformed manifest at {path}") from exc
