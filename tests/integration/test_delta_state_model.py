"""Compare the proposed row to local storage without running a Delta engine."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from lakehouse_lab.delivery import verify_batch
from lakehouse_lab.diagnostics.delta_state import DeltaStateRow
from lakehouse_lab.generation import GenerationConfig, execute_generation
from lakehouse_lab.generation.history import RequestConflictError, StateError
from lakehouse_lab.generation.state import NextIdentifiers, ReservationConfig
from lakehouse_lab.generation.state_store import StateStore

# SHA-256 of the original JSON bytes from main at 824268e for this fixture.
REFERENCE = "f724f16d6ea82bb6e41cf9dae85d58345a368e6c80ce70f343ed836c03ab23a4"
STATES = (
    "ffc20b1c31f4dbbe2b0dca4cf3b9baff8f27ac333e2c40dfe0e99460daa22967",
    "bf56849523aa887e6330b8669442b54fefa970594a77b24050b3e64127b26346",
    "37f81942c004a63d429151a5d0fe100466ec8bd278452e5f5c844e3eba783186",
    "0cb8accd7f8149fe9f95084a19c4c8ae3becc57173f6114e6131bc0f852788e3",
    "66618a344c319bdd5752ff98767d577583ff5c940491b27c73d142d02748acb7",
)


def test_local_state_compatibility_and_guarded_completion(tmp_path):
    stamp = datetime(2026, 1, 1, tzinfo=UTC)
    config = GenerationConfig(
        trials=1,
        genotypes_per_crop=2,
        genotypes_per_trial=2,
        replications=1,
        batch_id=UUID(int=101),
        generated_at=stamp,
    )
    roots = dict(
        state_root=tmp_path / "state",
        staging_root=tmp_path / "stage",
        output_root=tmp_path / "out",
    )
    store = StateStore(roots["state_root"], config.source_system)
    store.initialize(config)

    def check(row, version):
        assert row.transition_version == version
        assert row.revision == version // 2
        assert row.state_sha256 == STATES[version]
        assert row.reference_sha256 == REFERENCE
        assert row.state_json.encode() == store.state_path.read_bytes()
        assert row.reference_json.encode() == store.reference_path.read_bytes()
        assert row.load() == store.load()

    row = DeltaStateRow.initialize(config, updated_at=stamp)
    check(row, 0)
    for index, settings in enumerate(
        (
            ReservationConfig(config),
            ReservationConfig(
                replace(config, batch_id=UUID(int=102)), mode="incremental"
            ),
        ),
        start=1,
    ):
        key = UUID(int=index)
        version = index * 2 - 1
        pending = store.reserve(key, settings)
        row = row.reserve(
            key,
            settings,
            expected_version=version - 1,
            updated_at=stamp + timedelta(seconds=version),
        )
        check(row, version)
        result = execute_generation(key, settings, **roots)
        verified = verify_batch(result.manifest_path, roots["output_root"])
        assert result.status == "resumed"
        assert verified.record_count == (28 if index == 1 else 11)
        when = stamp + timedelta(seconds=version + 1)
        with pytest.raises(RequestConflictError, match="transition version"):
            row.advance(
                pending, verified, expected_version=version - 1, updated_at=when
            )
        with pytest.raises(StateError, match="matching pending"):
            row.advance(
                replace(pending, request_id=UUID(int=77)),
                verified,
                expected_version=version,
                updated_at=when,
            )
        with pytest.raises(StateError, match="Manifest differs"):
            row.advance(
                pending,
                replace(verified, source_system="other"),
                expected_version=version,
                updated_at=when,
            )
        row = row.advance(pending, verified, expected_version=version, updated_at=when)
        assert row.updated_at == when and row.pending_request_id is None
        check(row, version + 1)
        with pytest.raises(RequestConflictError):
            row.advance(pending, verified, expected_version=version, updated_at=when)
        assert execute_generation(key, settings, **roots).status == "already_completed"
        check(row, version + 1)
    state, _ = row.load()
    assert state.next_identifiers == NextIdentifiers(3, 5, 17)
    assert [entry.request_id for entry in state.completed_requests] == [
        UUID(int=1),
        UUID(int=2),
    ]
