"""Two bounded diagnostic executions with synthetic, driver-local deliveries."""

import re
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal
from uuid import UUID

from lakehouse_lab.generation import (
    GenerationConfig,
    generate_reserved_dataset,
    prepare_batch,
    serialize_dataset,
    to_source_records,
)
from lakehouse_lab.generation.history import RequestConflictError, StateError
from lakehouse_lab.generation.local_storage import LocalBatchPublisher
from lakehouse_lab.generation.state import NextIdentifiers, ReservationConfig

from .delta_sql import DeltaExperimentTable, ExecuteSQL
from .delta_state import DeltaStateRow, single_source_row

type Mode = Literal["probe", "recover"]


def _settings(source: str, index: int) -> ReservationConfig:
    config = GenerationConfig(
        source_system=source,
        trials=1,
        genotypes_per_crop=2,
        genotypes_per_trial=2,
        replications=1,
        batch_id=UUID(int=100 + index),
        generated_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    return ReservationConfig(config, mode="initial" if index == 1 else "incremental")


def _reserve(row: DeltaStateRow, index: int) -> DeltaStateRow:
    return row.reserve(
        UUID(int=index),
        _settings(row.source_system, index),
        expected_version=row.transition_version,
        updated_at=datetime.now(UTC),
    )


def _complete(row: DeltaStateRow) -> DeltaStateRow:
    """Verify a real temporary delivery before planning a state completion."""
    state, references = row.load()
    pending = state.pending_request
    if pending is None:
        raise StateError("Missing diagnostic reservation")
    source = to_source_records(generate_reserved_dataset(pending, references))
    with TemporaryDirectory() as directory:
        root = Path(directory)
        staged = serialize_dataset(source, root / "stage", pending.config.rows_per_file)
        prepared = prepare_batch(staged)
        publisher = LocalBatchPublisher(root / "delivery")
        publisher.publish(prepared)
        manifest, _ = publisher.verify(
            pending.batch_id,
            expected_manifest_sha256=sha256(prepared.manifest.to_bytes()).hexdigest(),
        )
        if manifest != prepared.manifest:
            raise StateError("Unexpected diagnostic inventory")
    return row.advance(
        pending,
        manifest,
        expected_version=row.transition_version,
        updated_at=datetime.now(UTC),
    )


def _require(ok: bool) -> None:
    if not ok:
        raise StateError("Unexpected diagnostic result")


def _expect_rejection(action: Callable, error: type[StateError]) -> None:
    try:
        action()
    except error:
        return
    raise StateError("Expected diagnostic rejection")


def _write_and_reload(
    table: DeltaExperimentTable, before: DeltaStateRow, after: DeltaStateRow
) -> DeltaStateRow:
    # Discard the acknowledgement. Only a fresh read can confirm the transition.
    try:
        table.update(before, after)
    except TimeoutError as error:
        # A response can be lost even though the write committed. Never reissue it.
        observed = table.read()
        if observed != after:
            raise StateError("Cannot confirm timed-out update") from error
        return observed
    observed = table.read()
    _require(observed == after)
    return observed


def _probe(table: DeltaExperimentTable, passed: list[str]) -> DeltaStateRow:
    first = _settings(table.source, 1)
    initial = DeltaStateRow.initialize(first.generation, updated_at=datetime.now(UTC))
    table.create()
    passed.append("DS-01")
    table.initialize(initial)
    _require(table.read() == initial)
    passed.append("DS-02")
    _expect_rejection(lambda: table.initialize(initial), RequestConflictError)
    passed.append("DS-03")
    _require(table.read().load() == initial.load())
    passed.append("DS-04")
    reserved = _write_and_reload(table, initial, _reserve(initial, 1))
    passed.append("DS-05")
    _require(_reserve(reserved, 1) is reserved)
    passed.append("DS-06")
    _expect_rejection(
        lambda: reserved.reserve(
            UUID(int=99), first, expected_version=1, updated_at=datetime.now(UTC)
        ),
        RequestConflictError,
    )
    passed.append("DS-07")
    completed = _write_and_reload(table, reserved, _complete(reserved))
    passed.append("DS-09")
    # Deliberately present the original version-zero write after completion.
    table.update(initial, reserved)
    _require(table.read() == completed)
    passed.append("DS-08")
    pending = _write_and_reload(table, completed, _reserve(completed, 2))
    _require(_reserve(pending, 2) is pending)
    passed.append("DS-10")
    return pending


def _recover(
    table: DeltaExperimentTable, digest: str, passed: list[str]
) -> DeltaStateRow:
    observed = table.read()
    # Reconstruct the deterministic checkpoint even if completion already committed.
    initial = DeltaStateRow.initialize(
        _settings(table.source, 1).generation, updated_at=datetime.now(UTC)
    )
    checkpoint = _reserve(_complete(_reserve(initial, 1)), 2)
    _require(checkpoint.state_sha256 == digest)
    if observed.transition_version == 3:
        _require(observed.state_sha256 == digest)
        checkpoint = observed
    else:
        _require(observed.transition_version == 4)
    final = _complete(checkpoint)
    if observed.transition_version == 4:
        _require(observed.state_sha256 == final.state_sha256)
    passed.append("DS-12")

    if observed.transition_version == 3:
        observed = _write_and_reload(table, checkpoint, final)
    state, _ = observed.load()
    _require(state.next_identifiers == NextIdentifiers(3, 5, 17))
    _require([entry.record_count for entry in state.completed_requests] == [28, 11])
    _require(table.read() == observed)
    passed.append("DS-11")

    # Inject invalid read results in memory. Keep the managed table intact.
    _expect_rejection(lambda: replace(observed, state_json="{}").load(), StateError)
    passed.append("DS-13")
    _expect_rejection(
        lambda: single_source_row([observed, observed], table.source), StateError
    )
    passed.append("DS-14")
    return observed


def run_delta_experiment(
    execute: ExecuteSQL, *, mode: Mode, experiment_id: UUID, checkpoint_sha256: str = ""
) -> dict:
    """Run one phase. Return only fixed labels, aggregate metrics and evidence."""
    if (
        mode not in ("probe", "recover")
        or (mode == "probe" and checkpoint_sha256 != "")
        or (mode == "recover" and not re.fullmatch("[a-f0-9]{64}", checkpoint_sha256))
    ):
        raise ValueError("Invalid diagnostic mode or checkpoint")
    table = DeltaExperimentTable(execute, experiment_id)
    passed = []
    row = (
        _probe(table, passed)
        if mode == "probe"
        else _recover(table, checkpoint_sha256, passed)
    )
    passed.append("DS-15")
    return dict(
        mode=mode,
        experiment_id=str(experiment_id),
        passed=sorted(passed),
        transition_version=row.transition_version,
        revision=row.revision,
        state_sha256=row.state_sha256,
        state_bytes=len(row.state_json.encode()),
        reference_bytes=len(row.reference_json.encode()),
        sql=table.metrics,
    )
