"""Pure Python model of the proposed Delta row and its guarded transitions."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from uuid import UUID

from lakehouse_lab.delivery import BatchManifest
from lakehouse_lab.generation.config import GenerationConfig
from lakehouse_lab.generation.history import RequestConflictError, StateError
from lakehouse_lab.generation.reference_data import ReferenceData
from lakehouse_lab.generation.state import (
    STATE_VERSION,
    PendingRequest,
    ReservationConfig,
    SourceState,
    validate_references,
)
from lakehouse_lab.generation.state_codec import (
    decode_references,
    decode_state,
    encode_state,
    initial_documents,
)


def _version(state: SourceState) -> int:
    # Each completed request has exactly one reservation and one completion.
    return 2 * state.revision + int(state.pending_request is not None)


def _pending_id(state: SourceState) -> str | None:
    return str(state.pending_request.request_id) if state.pending_request else None


@dataclass(frozen=True, slots=True)
class DeltaStateRow:
    """One experimental row. Validate loaded columns before planning any update."""

    source_system: str
    transition_version: int
    revision: int
    state_version: str
    state_json: str
    state_sha256: str
    reference_json: str
    reference_sha256: str
    pending_request_id: str | None
    updated_at: datetime

    @classmethod
    def initialize(
        cls, config: GenerationConfig, *, updated_at: datetime
    ) -> "DeltaStateRow":
        """Prepare a candidate insert. The storage layer must check source absence."""
        state, snapshot = initial_documents(config)
        return cls._build(state, snapshot.decode(), updated_at)

    @classmethod
    def _build(
        cls, state: SourceState, reference_json: str, updated_at: datetime
    ) -> "DeltaStateRow":
        raw = encode_state(state)
        return cls(
            source_system=state.source_system,
            transition_version=_version(state),
            revision=state.revision,
            state_version=STATE_VERSION,
            state_json=raw.decode(),
            state_sha256=sha256(raw).hexdigest(),
            reference_json=reference_json,
            reference_sha256=state.reference_sha256,
            pending_request_id=_pending_id(state),
            updated_at=updated_at,
        )

    def __post_init__(self) -> None:
        if not isinstance(self.updated_at, datetime) or self.updated_at.tzinfo != UTC:
            raise StateError("Expected a UTC update timestamp")
        if type(self.revision) is not int or type(self.transition_version) is not int:
            raise StateError("Expected integer revision and transition version")
        if not isinstance(self.state_json, str) or not isinstance(
            self.reference_json, str
        ):
            raise StateError("Expected JSON strings")

    def load(self) -> tuple[SourceState, ReferenceData]:
        """Check both document digests and every projected state column."""
        try:
            raw = self.state_json.encode()
            snapshot = self.reference_json.encode()
        except UnicodeEncodeError as exc:
            raise StateError("Invalid UTF-8 document") from exc
        if sha256(raw).hexdigest() != self.state_sha256:
            raise StateError("Stored state digest mismatch")
        state = decode_state(raw)
        if (
            self.state_version != STATE_VERSION
            or self.source_system != state.source_system
            or self.reference_sha256 != state.reference_sha256
            or self.revision != state.revision
            or self.transition_version != _version(state)
            or self.pending_request_id != _pending_id(state)
        ):
            raise StateError("Row columns differ from source state")
        references = decode_references(snapshot, state)
        if state.pending_request is not None:
            validate_references(state.pending_request.config, references)
        return state, references

    def _guard(self, expected_version: int) -> tuple[SourceState, ReferenceData]:
        state, refs = self.load()
        if (
            type(expected_version) is not int
            or expected_version != self.transition_version
        ):
            raise RequestConflictError("Stale or invalid transition version")
        return state, refs

    def reserve(
        self,
        request_id: UUID,
        config: ReservationConfig,
        *,
        expected_version: int,
        updated_at: datetime,
    ) -> "DeltaStateRow":
        """Plan one reservation. An identical pending retry is a read-only operation."""
        state, refs = self._guard(expected_version)
        validate_references(config, refs)
        updated = state.reserve(request_id, config)
        if updated == state:
            return self
        return self._build(updated, self.reference_json, updated_at)

    def advance(
        self,
        pending: PendingRequest,
        manifest: BatchManifest,
        *,
        expected_version: int,
        updated_at: datetime,
    ) -> "DeltaStateRow":
        """Plan a completion only after independent verification by the caller."""
        state, _ = self._guard(expected_version)
        updated = state.advance(pending, manifest)
        return self._build(updated, self.reference_json, updated_at)


def single_source_row(
    rows: Sequence[DeltaStateRow], source_system: str
) -> DeltaStateRow:
    """Reject a missing, duplicate or misdirected source lookup before mutation."""
    if len(rows) != 1:
        raise StateError("Expected exactly one source row")
    row = rows[0]
    if row.source_system != source_system:
        raise StateError("Unexpected source system")
    row.load()
    return row
