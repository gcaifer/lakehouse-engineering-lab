"""Inject failures through the storage protocols around real local writes."""

from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import UUID

import pytest

from lakehouse_lab.delivery import FileIntegrityError, verify_batch
from lakehouse_lab.generation import GenerationConfig, execute_generation
from lakehouse_lab.generation.coordinator import coordinate_generation
from lakehouse_lab.generation.local_storage import LocalBatchPublisher
from lakehouse_lab.generation.state import NextIdentifiers, ReservationConfig
from lakehouse_lab.generation.state_store import StateStore
from lakehouse_lab.generation.storage import BatchPublisher, SourceStateRepository

FIRST = UUID(int=1)
SECOND = UUID(int=2)


@pytest.fixture
def source(tmp_path):
    config = GenerationConfig(
        trials=1,
        genotypes_per_crop=2,
        genotypes_per_trial=2,
        replications=1,
        batch_id=UUID(int=101),
        generated_at=datetime(2026, 1, 1, tzinfo=UTC),
    )
    roots = dict(
        state_root=tmp_path / "state",
        staging_root=tmp_path / "stage",
        output_root=tmp_path / "delivery",
    )
    store = StateStore(roots["state_root"], config.source_system)
    store.initialize(config)
    initial = ReservationConfig(config)
    execute_generation(FIRST, initial, **roots)
    increment = ReservationConfig(
        replace(config, batch_id=UUID(int=102)), mode="incremental"
    )
    return roots, store, initial, increment


def _snapshot(root):
    return {
        path: (path.stat().st_ino, path.read_bytes())
        for path in root.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize(
    "operation,timing,visible,retry_status",
    [
        ("load", "before", False, "published"),
        ("reserve", "before", False, "published"),
        ("reserve", "after", False, "resumed"),
        ("publish", "before", False, "resumed"),
        ("publish", "after", True, "resumed"),
        ("verify", "before", True, "resumed"),
        ("advance", "before", True, "resumed"),
        ("advance", "after", True, "already_completed"),
    ],
)
def test_incremental_retry_after_timeout(
    source, operation, timing, visible, retry_status
):
    roots, store, _, increment = source
    root = roots["output_root"]
    first_delivery = _snapshot(root)
    before, _ = store.load()
    local = LocalBatchPublisher(root)
    repository = Mock(spec_set=SourceStateRepository, wraps=store)
    publisher = Mock(spec_set=BatchPublisher, wraps=local)
    if operation in ("publish", "verify"):
        target, adapter = publisher, local
    else:
        target, adapter = repository, store

    def timeout(*args, **kwargs):
        if timing == "after":
            getattr(adapter, operation)(*args, **kwargs)
        raise TimeoutError(operation)

    getattr(target, operation).side_effect = timeout
    with pytest.raises(TimeoutError, match=operation):
        coordinate_generation(
            SECOND,
            increment,
            repository=repository,
            publisher=publisher,
            staging_root=roots["staging_root"],
        )

    interrupted, _ = store.load()
    batch_id = increment.generation.batch_id
    marker = root / "control" / f"{batch_id}.json"
    assert marker.exists() == visible
    if not visible:
        assert not (root / "published" / str(batch_id)).exists()
    if retry_status == "published":
        assert interrupted == before
        assert not (roots["staging_root"] / str(SECOND)).exists()
    elif retry_status == "resumed":
        assert interrupted == before.reserve(SECOND, increment)
    else:
        assert interrupted.revision == 2 and interrupted.pending_request is None

    # Reopen both adapters through the public API after the ambiguous outcome.
    existing = _snapshot(root)
    assert first_delivery.items() <= existing.items()
    if visible:
        assert verify_batch(marker, root).record_count == 11
    result = execute_generation(SECOND, increment, **roots)
    assert result.status == retry_status and result.batch_id == batch_id
    assert result.manifest_path == marker
    assert verify_batch(marker, root).record_count == 11
    delivery = _snapshot(root)
    assert existing.items() <= delivery.items()
    if visible:
        assert existing == delivery
    final, _ = store.load()
    assert final.revision == result.revision == 2 and final.pending_request is None
    assert final.next_identifiers == NextIdentifiers(3, 5, 17)
    assert [entry.request_id for entry in final.completed_requests] == [FIRST, SECOND]
    if retry_status == "already_completed":
        assert interrupted == final
    assert execute_generation(SECOND, increment, **roots) == replace(
        result, status="already_completed"
    )
    assert store.load()[0] == final and _snapshot(root) == delivery


@pytest.mark.parametrize("completed", [False, True])
def test_inconsistent_verification_preserves_pending_work(source, completed):
    roots, store, initial, increment = source
    pending = store.reserve(SECOND, increment)
    local = LocalBatchPublisher(roots["output_root"])
    publisher = Mock(spec_set=BatchPublisher, wraps=local)
    repository = Mock(spec_set=SourceStateRepository, wraps=store)

    def wrong_inventory(batch_id, *, expected_manifest_sha256):
        manifest, path = local.verify(
            batch_id, expected_manifest_sha256=expected_manifest_sha256
        )
        return replace(manifest, source_system="other"), path

    publisher.verify.side_effect = wrong_inventory
    request, settings = (FIRST, initial) if completed else (SECOND, increment)
    with pytest.raises(FileIntegrityError):
        coordinate_generation(
            request,
            settings,
            repository=repository,
            publisher=publisher,
            staging_root=roots["staging_root"],
        )
    repository.advance.assert_not_called()
    if completed:
        repository.reserve.assert_not_called()
        publisher.publish.assert_not_called()
    state, _ = store.load()
    assert state.revision == 1 and state.pending_request == pending
    assert execute_generation(SECOND, increment, **roots).status == "resumed"
