"""Storage contracts for single-writer generation and recovery."""

from pathlib import Path
from typing import Protocol
from uuid import UUID

from lakehouse_lab.delivery import BatchManifest

from .config import GenerationConfig
from .publication import PreparedBatch, PublicationResult
from .reference_data import ReferenceData
from .state import PendingRequest, ReservationConfig, SourceState


class SourceStateRepository(Protocol):
    """Persist one source's state and clean reference snapshot."""

    def initialize(self, config: GenerationConfig) -> SourceState:
        """Create revision zero with clean references. Reject existing sources."""
        ...

    def load(self) -> tuple[SourceState, ReferenceData]:
        """Return validated state and references matching its source and digest."""
        ...

    def reserve(self, request_id: UUID, config: ReservationConfig) -> PendingRequest:
        """Persist the reservation before staging, leaving committed counters intact.

        Return the same pending reservation for an identical retry. Reject a
        conflicting request or configuration while a reservation is pending.
        """
        ...

    def advance(self, pending: PendingRequest, manifest: BatchManifest) -> SourceState:
        """Commit only the current reservation after the caller verifies delivery.

        Advance counters and revision, append history and clear the reservation
        in one transition. Reject stale reservations and mismatched manifests.
        """
        ...


class BatchPublisher(Protocol):
    """Publish and independently verify immutable batches at one stable root."""

    def publish(self, prepared: PreparedBatch) -> PublicationResult:
        """Verify all published parts before installing the completion manifest.

        Reuse identical files on retry. Reject conflicts without replacing files.
        """
        ...

    def verify(
        self, batch_id: UUID, *, expected_manifest_sha256: str
    ) -> tuple[BatchManifest, Path]:
        """Return the verified manifest and its published path without using staging.

        Check the batch identity, the SHA-256 of the exact stored manifest bytes
        and every referenced part. Fail on missing or altered evidence. The caller
        supplies the digest from the prepared manifest or the completion history.
        """
        ...
