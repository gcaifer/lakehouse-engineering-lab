"""Bounded SQL for one isolated, single-writer Delta diagnostic table."""

from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from time import perf_counter
from uuid import UUID

from lakehouse_lab.generation.history import RequestConflictError, StateError

from .delta_state import DeltaStateRow, single_source_row

type ExecuteSQL = Callable[[str, dict], list[dict]]
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_COLUMNS = """source_system, transition_version, revision, state_version,
    state_json, state_sha256, reference_json, reference_sha256, pending_request_id"""


def _parameters(row: DeltaStateRow) -> dict:
    params = asdict(row)
    params["updated_at"] = (row.updated_at - _EPOCH) // timedelta(microseconds=1)
    return params


def _decode(record: dict) -> DeltaStateRow:
    data = dict(record)
    micros = data.pop("updated_at_us")
    if type(micros) is not int:
        raise StateError("Invalid diagnostic update time")
    return DeltaStateRow(**data, updated_at=_EPOCH + timedelta(microseconds=micros))


class DeltaExperimentTable:
    """Only accepts a synthetic experiment ID. No caller-supplied SQL identifiers."""

    def __init__(self, execute: ExecuteSQL, experiment_id: UUID) -> None:
        if type(experiment_id) is not UUID or experiment_id.version != 4:
            raise ValueError("Expected a version 4 experiment UUID")
        self._execute = execute
        self._table = (
            "lakehouse_lab_dev.metadata.generator_state_experiment_" + experiment_id.hex
        )
        self.source = "diag_" + experiment_id.hex
        self._deadline = perf_counter() + 300
        self.metrics: list[dict] = []

    def _run(self, statement: str, params: dict) -> list[dict]:
        start = perf_counter()
        if start >= self._deadline or len(self.metrics) >= 24:
            raise TimeoutError("Diagnostic SQL budget exhausted")
        metric = {"operation": statement.split()[0], "outcome": "error"}
        try:
            rows = self._execute(statement, params)
            metric["outcome"] = "returned"
            return rows
        except TimeoutError:
            metric["outcome"] = "timeout"
            raise
        finally:
            metric["duration_ms"] = round((perf_counter() - start) * 1000)
            self.metrics.append(metric)

    def create(self) -> None:
        """Fail on collision. Never replace or drop an existing table."""
        self._run(
            f"""CREATE TABLE {self._table} (
                source_system STRING NOT NULL,
                transition_version BIGINT NOT NULL,
                revision BIGINT NOT NULL,
                state_version STRING NOT NULL,
                state_json STRING NOT NULL,
                state_sha256 STRING NOT NULL,
                reference_json STRING NOT NULL,
                reference_sha256 STRING NOT NULL,
                pending_request_id STRING,
                updated_at TIMESTAMP NOT NULL
            ) USING DELTA""",
            {},
        )

    def _rows(self) -> list[DeltaStateRow]:
        records = self._run(
            f"""SELECT {_COLUMNS}, unix_micros(updated_at) AS updated_at_us
                FROM {self._table} LIMIT 2""",
            {},
        )
        return [_decode(record) for record in records]

    def read(self) -> DeltaStateRow:
        """Refuse empty, ambiguous, foreign and inconsistent snapshots."""
        return single_source_row(self._rows(), self.source)

    def initialize(self, row: DeltaStateRow) -> None:
        """Serialize initialization under the one-writer assumption."""
        row.load()
        if row.source_system != self.source or row.transition_version != 0:
            raise StateError("Expected this experiment's initial row")
        if self._rows():
            raise RequestConflictError("Experiment table already initialized")
        self._run(
            f"""INSERT INTO {self._table} ({_COLUMNS}, updated_at)
            VALUES (:source_system, :transition_version, :revision, :state_version,
                :state_json, :state_sha256, :reference_json, :reference_sha256,
                CAST(:pending_request_id AS STRING), timestamp_micros(:updated_at))""",
            _parameters(row),
        )

    def update(self, previous: DeltaStateRow, candidate: DeltaStateRow) -> None:
        """Issue one conditional update. The caller must reload to learn the outcome."""
        before, _ = previous.load()
        after, _ = candidate.load()
        if (
            previous.source_system != self.source
            or candidate.source_system != self.source
            or candidate.reference_json != previous.reference_json
            or candidate.transition_version != previous.transition_version + 1
            or after.completed_requests[: before.revision] != before.completed_requests
        ):
            raise StateError("Invalid diagnostic transition")
        pending = before.pending_request
        if pending is not None:
            entry = after.completed_requests[-1]
            if (
                entry.request_id != pending.request_id
                or entry.batch_id != pending.batch_id
                or entry.identifiers != pending.identifiers
                or entry.generated_at != pending.generated_at
                or entry.configuration_sha256 != pending.config.fingerprint
            ):
                raise StateError("Completion differs from the reservation")
        params = _parameters(candidate)
        self._run(
            f"""UPDATE {self._table}
            SET transition_version = :transition_version,
                revision = :revision,
                state_json = :state_json,
                state_sha256 = :state_sha256,
                pending_request_id = CAST(:pending_request_id AS STRING),
                updated_at = timestamp_micros(:updated_at)
            WHERE source_system = :source_system
              AND state_version = :state_version
              AND reference_sha256 = :reference_sha256
              AND reference_json = :reference_json
              AND revision = :expected_revision
              AND transition_version = :expected_version
              AND pending_request_id <=> CAST(:expected_pending AS STRING)
              AND state_sha256 = :expected_digest
              AND state_json = :expected_json""",
            dict(
                params,
                expected_version=previous.transition_version,
                expected_revision=previous.revision,
                expected_pending=previous.pending_request_id,
                expected_digest=previous.state_sha256,
                expected_json=previous.state_json,
            ),
        )
