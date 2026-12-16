import json
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import UUID

import pytest

from lakehouse_lab.diagnostics.delta_state import DeltaStateRow, single_source_row
from lakehouse_lab.generation import GenerationConfig
from lakehouse_lab.generation.history import RequestConflictError, StateError
from lakehouse_lab.generation.state import ReservationConfig, canonical_json
from lakehouse_lab.generation.state_codec import encode_state, initial_documents

NOW = datetime(2026, 1, 1, tzinfo=UTC)
LATER = NOW + timedelta(seconds=1)
KEY = UUID(int=1)
CONFIG = GenerationConfig(
    trials=1,
    genotypes_per_crop=2,
    genotypes_per_trial=2,
    replications=1,
    batch_id=UUID(int=101),
    generated_at=NOW,
)
SETTINGS = ReservationConfig(CONFIG)


@pytest.fixture
def initial():
    return DeltaStateRow.initialize(CONFIG, updated_at=NOW)


@pytest.fixture
def reserved(initial):
    return initial.reserve(KEY, SETTINGS, expected_version=0, updated_at=LATER)


def test_require_exactly_one_matching_source(initial):
    source = CONFIG.source_system
    assert single_source_row([initial], source) is initial
    for rows in ([], [initial, initial]):
        with pytest.raises(StateError, match="exactly one"):
            single_source_row(rows, source)
    with pytest.raises(StateError, match="source system"):
        single_source_row([initial], "another")


def test_reloaded_pending_retry_has_no_transition(reserved):
    reopened = DeltaStateRow(**asdict(reserved))
    assert reopened.transition_version == 1 and reopened.revision == 0
    assert reopened.pending_request_id == str(KEY)
    retry = reopened.reserve(
        KEY, SETTINGS, expected_version=1, updated_at=LATER + timedelta(seconds=1)
    )
    assert retry is reopened
    assert retry.updated_at == LATER
    state, _ = retry.load()
    assert state.pending_request.identifiers.start == state.next_identifiers


@pytest.mark.parametrize("version", [0, 2, True, 1.0, None])
def test_stale_or_invalid_guard_blocks_reservation(reserved, version):
    with pytest.raises(RequestConflictError, match="transition version"):
        reserved.reserve(KEY, SETTINGS, expected_version=version, updated_at=LATER)


def test_reject_changed_request_and_references(reserved):
    with pytest.raises(RequestConflictError):
        reserved.reserve(UUID(int=2), SETTINGS, expected_version=1, updated_at=LATER)
    with pytest.raises(RequestConflictError):
        reserved.reserve(
            KEY,
            replace(SETTINGS, rows_per_file=5),
            expected_version=1,
            updated_at=LATER,
        )
    with pytest.raises(StateError, match="reference snapshot"):
        reserved.reserve(
            KEY,
            ReservationConfig(replace(CONFIG, locations=2)),
            expected_version=1,
            updated_at=LATER,
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("source_system", "another"),
        ("state_version", "1.0.0"),
        ("transition_version", 0),
        ("transition_version", True),
        ("revision", 1),
        ("revision", False),
        ("pending_request_id", None),
        ("pending_request_id", str(UUID(int=5))),
        ("state_sha256", "a" * 64),
        ("reference_sha256", "b" * 64),
        ("state_json", None),
        ("reference_json", b"{}"),
        ("reference_json", "{}"),
        ("state_json", "\ud800"),
        ("updated_at", NOW.replace(tzinfo=None)),
    ],
)
def test_reject_corrupt_row_before_retry(reserved, field, value):
    with pytest.raises(StateError):
        bad = replace(reserved, **{field: value})
        bad.reserve(KEY, SETTINGS, expected_version=1, updated_at=LATER)


def test_row_digest_does_not_bypass_document_checksum(reserved):
    data = json.loads(reserved.state_json)
    data["state_sha256"] = "a" * 64
    raw = canonical_json(data)
    bad = replace(
        reserved, state_json=raw.decode(), state_sha256=sha256(raw).hexdigest()
    )
    with pytest.raises(StateError, match="State checksum"):
        bad.load()


def test_pending_request_must_match_snapshot_even_with_valid_digests(reserved):
    state, _ = reserved.load()
    other, snapshot = initial_documents(replace(CONFIG, locations=2))
    raw = encode_state(replace(state, reference_sha256=other.reference_sha256))
    bad = replace(
        reserved,
        state_json=raw.decode(),
        state_sha256=sha256(raw).hexdigest(),
        reference_json=snapshot.decode(),
        reference_sha256=other.reference_sha256,
    )
    with pytest.raises(StateError, match="reference snapshot"):
        bad.load()
