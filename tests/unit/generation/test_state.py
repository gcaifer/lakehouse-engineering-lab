from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest

from lakehouse_lab.generation import AnomalyConfig, GenerationConfig
from lakehouse_lab.generation.state import (
    RESERVED_PLOT_START,
    NextIdentifiers,
    Reservation,
    ReservationConfig,
    SourceState,
    StateError,
)


def test_consecutive_reservations_consume_clean_counts_only(inventory):
    config = GenerationConfig()
    state = SourceState(config.source_system, "a" * 64)
    settings = ReservationConfig(
        config,
        anomalies=AnomalyConfig(
            enabled=True, duplicate_record=0.01, invalid_identifier=0.1
        ),
    )
    reserved = state.reserve(UUID(int=1), settings)
    assert reserved.next_identifiers == NextIdentifiers()
    first = reserved.pending_request
    assert first.identifiers == Reservation(
        NextIdentifiers(), NextIdentifiers(11, 1501, 6001)
    )
    committed = reserved.advance(first, inventory(first))
    assert committed.last_completed_batch_id == first.batch_id
    assert committed.revision == 1 and committed.pending_request is None
    incremental = ReservationConfig(replace(config, trials=2), mode="incremental")
    for revision in (1, 2):
        pending = committed.reserve(UUID(int=revision + 1), incremental)
        request = pending.pending_request
        assert request.base_revision == revision
        assert request.identifiers.start == committed.next_identifiers
        committed = pending.advance(request, inventory(request))
    assert committed.next_identifiers == NextIdentifiers(15, 2101, 8401)


def test_fingerprint_covers_explicit_inputs_and_normalizes_rates():
    config = GenerationConfig()
    settings = ReservationConfig(
        config, anomalies=AnomalyConfig(enabled=True, missing_value=0.1)
    )
    equivalent = replace(
        settings, anomalies=AnomalyConfig(enabled=True, missing_value=Decimal("0.1000"))
    )
    assert settings.fingerprint == equivalent.fingerprint
    alternatives = [
        replace(settings, mode="incremental"),
        replace(settings, rows_per_file=10),
        replace(settings, anomalies=replace(settings.anomalies, seed=43)),
        *(
            replace(settings, generation=replace(config, **params))
            for params in [
                {"seed": 123},
                {"source_system": "other"},
                {"batch_id": UUID(int=1)},
                {"generated_at": datetime(2026, 1, 1, tzinfo=UTC)},
            ]
        ),
    ]
    assert all(settings.fingerprint != item.fingerprint for item in alternatives)


@pytest.mark.parametrize("invalid", [0, -1, True, 1.5, "1"])
def test_invalid_sequences_and_partition_limits(invalid):
    with pytest.raises(StateError):
        NextIdentifiers(plot=invalid)
    with pytest.raises(StateError):
        ReservationConfig(GenerationConfig(), rows_per_file=invalid)


def test_plot_exhaustion_at_exclusive_stop():
    one = GenerationConfig(trials=1, genotypes_per_trial=1, replications=1)
    start = NextIdentifiers(plot=RESERVED_PLOT_START - 1)
    last = Reservation.allocate(start, one)
    assert last.start.plot == 899999
    assert last.stop.plot == 900000
    with pytest.raises(StateError, match="exhausted"):
        Reservation.allocate(last.stop, one)
    with pytest.raises(StateError, match="exhausted"):
        Reservation.allocate(start, replace(one, trials=2))


def test_invalid_pending_and_state_transitions(inventory):
    state = SourceState("synthetic_field_trials", "a" * 64)
    config = ReservationConfig(GenerationConfig())
    with pytest.raises(StateError):
        state.reserve("not a UUID", config)
    with pytest.raises(StateError):
        state.reserve(UUID(int=1), replace(config, mode="incremental"))
    pending = state.reserve(UUID(int=1), config)
    request = pending.pending_request
    manifest = inventory(request)
    with pytest.raises(StateError):
        pending.advance(replace(request, batch_id=UUID(int=9)), manifest)
    committed = pending.advance(request, manifest)
    with pytest.raises(StateError):
        committed.advance(request, manifest)
    with pytest.raises(StateError):
        committed.reserve(UUID(int=2), config)
    with pytest.raises(StateError):
        replace(committed, next_identifiers=NextIdentifiers(11, 1501, 6061))
    with pytest.raises(StateError):
        replace(committed, revision=True)
    with pytest.raises(StateError):
        replace(pending, pending_request=replace(request, base_revision=1))
    with pytest.raises(StateError):
        replace(request, identifiers=Reservation(NextIdentifiers(), NextIdentifiers()))
    with pytest.raises(StateError):
        replace(
            config,
            mode="incremental",
            anomalies=AnomalyConfig(enabled=True, invalid_category=0.1),
        )
