"""Single-writer execution and recovery for local synthetic deliveries."""

from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

from lakehouse_lab.delivery import FileIntegrityError, verify_batch
from lakehouse_lab.delivery.schema import Mode
from lakehouse_lab.delivery.validation import calculate_sha256, checked_path

from .anomalies import inject_anomalies
from .history import CompletedRequest, RequestConflictError
from .incremental import generate_reserved_dataset
from .publication import prepare_batch, publish_batch
from .serialization import serialize_dataset
from .state import ReservationConfig
from .state_store import StateStore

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
    """Run or retry a request against an initialized source and stable output root."""
    store = StateStore(state_root, config.generation.source_system)
    state, references = store.load()
    root = Path(output_root)
    for entry in state.completed_requests:
        if entry.request_id != request_id:
            continue
        if entry.configuration_sha256 != config.fingerprint:
            raise RequestConflictError(
                "Completed request has a different configuration"
            )
        path = checked_path(root, f"control/{entry.batch_id}.json")
        if not path.is_file() or calculate_sha256(path) != entry.manifest_sha256:
            raise FileIntegrityError("Missing or modified completed manifest")
        verified = verify_batch(path, root)
        if (
            verified.source_system != state.source_system
            or verified.mode != entry.mode
            or verified.record_count != entry.record_count
            or len(verified.files) != entry.file_count
            or verified.generated_at
            != entry.generated_at.isoformat().replace("+00:00", "Z")
        ):
            raise FileIntegrityError("Published inventory differs from history")
        return _result(entry, "already_completed", path)

    pending = store.reserve(request_id, config)
    data = generate_reserved_dataset(pending, references)
    source = inject_anomalies(data, pending.config.anomalies).dataset
    attempt = checked_path(Path(staging_root), f"{request_id}/{uuid4()}")
    staged = serialize_dataset(source, attempt, pending.config.rows_per_file)
    prepared = prepare_batch(staged)
    published = publish_batch(prepared.batch_directory, root)
    path = published.manifest_path
    verified = verify_batch(path, root)
    if verified != prepared.manifest or path.read_bytes() != verified.to_bytes():
        raise FileIntegrityError("Published manifest differs from prepared delivery")
    committed = store.advance(pending, verified)
    status = (
        "resumed"
        if state.pending_request or published.status != "published"
        else "published"
    )
    return _result(committed.completed_requests[-1], status, path)
