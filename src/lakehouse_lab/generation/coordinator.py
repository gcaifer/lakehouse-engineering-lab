"""Single-writer generation with injected storage and local temporary staging."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

from lakehouse_lab.delivery import FileIntegrityError
from lakehouse_lab.delivery.schema import Mode
from lakehouse_lab.delivery.validation import checked_path

from .anomalies import inject_anomalies
from .history import CompletedRequest, RequestConflictError, StateError
from .incremental import generate_reserved_dataset
from .local_storage import LocalBatchPublisher
from .publication import prepare_batch
from .serialization import serialize_dataset
from .state import ReservationConfig
from .state_store import StateStore
from .storage import BatchPublisher, SourceStateRepository

type ExecutionStatus = Literal["published", "resumed", "already_completed"]


@dataclass(frozen=True, slots=True)
class GenerationResult:
    request_id: UUID
    batch_id: UUID
    mode: Mode
    status: ExecutionStatus
    revision: int
    record_count: int
    file_count: int
    manifest_path: Path


def _result(
    entry: CompletedRequest, status: ExecutionStatus, path: Path
) -> GenerationResult:
    return GenerationResult(
        entry.request_id,
        entry.batch_id,
        entry.mode,
        status,
        entry.revision,
        entry.record_count,
        entry.file_count,
        path,
    )


def execute_generation(
    request_id: UUID,
    config: ReservationConfig,
    *,
    state_root: str | Path,
    staging_root: str | Path,
    output_root: str | Path,
) -> GenerationResult:
    """Run or retry a request with local state and a stable delivery root."""
    return coordinate_generation(
        request_id,
        config,
        repository=StateStore(state_root, config.generation.source_system),
        publisher=LocalBatchPublisher(output_root),
        staging_root=staging_root,
    )


def coordinate_generation(
    request_id: UUID,
    config: ReservationConfig,
    *,
    repository: SourceStateRepository,
    publisher: BatchPublisher,
    staging_root: str | Path,
) -> GenerationResult:
    """Run or recover one request using the same source and publisher across retries."""
    state, references = repository.load()
    if state.source_system != config.generation.source_system:
        raise StateError("Repository belongs to another source")
    for entry in state.completed_requests:
        if entry.request_id != request_id:
            continue
        if entry.configuration_sha256 != config.fingerprint:
            raise RequestConflictError(
                "Completed request has a different configuration"
            )
        verified, path = publisher.verify(
            entry.batch_id, expected_manifest_sha256=entry.manifest_sha256
        )
        if (
            verified.batch_id != str(entry.batch_id)
            or verified.source_system != state.source_system
            or verified.mode != entry.mode
            or verified.record_count != entry.record_count
            or len(verified.files) != entry.file_count
            or verified.generated_at
            != entry.generated_at.isoformat().replace("+00:00", "Z")
        ):
            raise FileIntegrityError("Published inventory differs from history")
        return _result(entry, "already_completed", path)

    pending = repository.reserve(request_id, config)
    data = generate_reserved_dataset(pending, references)
    source = inject_anomalies(data, pending.config.anomalies).dataset
    attempt = checked_path(Path(staging_root), f"{request_id}/{uuid4()}")
    staged = serialize_dataset(source, attempt, pending.config.rows_per_file)
    prepared = prepare_batch(staged)
    published = publisher.publish(prepared)
    verified, path = publisher.verify(
        pending.batch_id,
        expected_manifest_sha256=sha256(prepared.manifest.to_bytes()).hexdigest(),
    )
    if verified != prepared.manifest:
        raise FileIntegrityError("Published manifest differs from prepared delivery")
    committed = repository.advance(pending, verified)
    status = (
        "resumed"
        if state.pending_request or published.status != "published"
        else "published"
    )
    return _result(committed.completed_requests[-1], status, path)
