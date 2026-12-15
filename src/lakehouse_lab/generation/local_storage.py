"""Local batch publication for a single writer at a trusted delivery root."""

from pathlib import Path
from uuid import UUID

from lakehouse_lab.delivery import (
    BatchManifest,
    FileIntegrityError,
    PublicationConflictError,
    verify_batch,
)
from lakehouse_lab.delivery.validation import calculate_sha256, checked_path

from .publication import PreparedBatch, PublicationResult, publish_batch


class LocalBatchPublisher:
    """Adapt hard-link publication and independent verification to one root."""

    def __init__(self, output_root: str | Path) -> None:
        self._root = Path(output_root)

    def publish(self, prepared: PreparedBatch) -> PublicationResult:
        """Bind the directory-based publisher to the caller's prepared inventory."""
        directory = prepared.batch_directory
        inventory = directory / "manifest.json"
        expected = prepared.manifest.to_bytes()
        if (
            directory.is_symlink()
            or inventory.is_symlink()
            or not inventory.is_file()
            or inventory.read_bytes() != expected
        ):
            raise FileIntegrityError("Missing or modified prepared manifest")

        result = publish_batch(directory, self._root)
        # A retry may find equivalent JSON with different bytes on disk.
        if result.status == "already_published" and (
            result.manifest_path.read_bytes() != expected
        ):
            raise PublicationConflictError("Completed manifest bytes differ")
        return result

    def verify(
        self, batch_id: UUID, *, expected_manifest_sha256: str
    ) -> tuple[BatchManifest, Path]:
        """Check the stored bytes and independently verify every published part."""
        path = checked_path(self._root, f"control/{batch_id}.json")
        if not path.is_file() or calculate_sha256(path) != expected_manifest_sha256:
            raise FileIntegrityError("Missing or modified published manifest")
        return verify_batch(path, self._root), path
