from dataclasses import replace
from hashlib import sha256
from uuid import UUID

import pytest

from lakehouse_lab.generation import AnomalyConfig
from lakehouse_lab.generation.state import ReservationConfig, StateError
from lakehouse_lab.generation.state_codec import (
    decode_references,
    decode_state,
    encode_references,
    encode_state,
    initial_documents,
)


def test_canonical_documents_round_trip(config, inventory):
    state, snapshot = initial_documents(config)
    refs = decode_references(snapshot, state)
    assert encode_references(config.source_system, refs) == snapshot
    settings = ReservationConfig(
        config, anomalies=AnomalyConfig(enabled=True, duplicate_record=0.125)
    )
    reserved = state.reserve(UUID(int=42), settings)
    pending = reserved.pending_request
    complete = reserved.advance(pending, inventory(pending))
    for version in (state, reserved, complete):
        raw = encode_state(version)
        restored = decode_state(raw)
        assert restored == version
        assert encode_state(restored) == raw
        assert decode_references(snapshot, restored) == refs


@pytest.mark.parametrize("raw", [b"{}", b"null", b"\xff", b'{"seasons":[{}]}'])
def test_invalid_snapshot_with_matching_digest_is_a_state_error(config, raw):
    state, _ = initial_documents(config)
    with pytest.raises(StateError, match="Invalid reference snapshot"):
        decode_references(raw, replace(state, reference_sha256=sha256(raw).hexdigest()))


def test_reject_wrong_source_and_equivalent_noncanonical_bytes(config):
    state, snapshot = initial_documents(config)
    with pytest.raises(StateError, match="Unexpected reference"):
        decode_references(snapshot, replace(state, source_system="another"))
    with pytest.raises(StateError, match="Noncanonical"):
        decode_state(encode_state(state) + b" ")
    with pytest.raises(StateError, match="Reference checksum"):
        decode_references(snapshot + b" ", state)
