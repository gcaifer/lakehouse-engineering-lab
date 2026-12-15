"""Immutable completion records for a single source."""

import re
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from typing import TYPE_CHECKING
from uuid import UUID

from lakehouse_lab.delivery import BatchManifest
from lakehouse_lab.delivery.schema import Mode

if TYPE_CHECKING:
    from .state import PendingRequest, Reservation


class StateError(ValueError):
    """An invalid state or request would make allocation unsafe."""


class RequestConflictError(StateError):
    """A request cannot replace pending work or change a completed request."""


class ConfigurationError(StateError):
    """The requested inputs are invalid for this delivery."""


@dataclass(frozen=True, slots=True)
class CompletedRequest:
    request_id: UUID
    batch_id: UUID
    generated_at: datetime
    revision: int
    mode: Mode
    identifiers: "Reservation"
    configuration_sha256: str
    manifest_sha256: str
    record_count: int
    file_count: int

    def __post_init__(self) -> None:
        if not isinstance(self.request_id, UUID) or not isinstance(self.batch_id, UUID):
            raise StateError("Invalid completion identity")
        if self.generated_at.tzinfo != UTC or self.generated_at.microsecond:
            raise StateError("Invalid completion timestamp")
        for digest in (self.configuration_sha256, self.manifest_sha256):
            if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
                raise StateError("Invalid completion digest")
        for count in (self.revision, self.record_count, self.file_count):
            if type(count) is not int or count < 1:
                raise StateError("Invalid completion count or revision")
        if self.mode != ("initial" if self.revision == 1 else "incremental"):
            raise StateError("Invalid completion mode")
        start, stop = self.identifiers.start, self.identifiers.stop
        plots = stop.plot - start.plot
        trials = stop.trial - start.trial
        if not 0 < trials <= plots or stop.observation - start.observation != 4 * plots:
            raise StateError("Invalid completed identifier range")
        entities = 8 if self.mode == "initial" else 3
        if (
            not entities <= self.file_count <= min(self.record_count, 9999 * entities)
            or self.record_count < trials + 5 * plots
        ):
            raise StateError("Invalid completed inventory")

    @classmethod
    def from_verified(
        cls, pending: "PendingRequest", manifest: BatchManifest
    ) -> "CompletedRequest":
        """Bind the caller's verified inventory to the reserved request."""
        counts = Counter()
        for part in manifest.files:
            counts[part.entity] += part.record_count
            if not 0 < part.record_count <= pending.config.rows_per_file:
                raise StateError("Manifest part size differs from pending request")
        if (
            counts != pending.config.expected_counts()
            or manifest.batch_id != str(pending.batch_id)
            or manifest.generated_at
            != pending.generated_at.isoformat().replace("+00:00", "Z")
            or manifest.source_system != pending.config.generation.source_system
            or manifest.mode != pending.config.mode
        ):
            raise StateError("Manifest differs from pending request")
        return cls(
            pending.request_id,
            pending.batch_id,
            pending.generated_at,
            pending.base_revision + 1,
            pending.config.mode,
            pending.identifiers,
            pending.config.fingerprint,
            sha256(manifest.to_bytes()).hexdigest(),
            manifest.record_count,
            len(manifest.files),
        )
