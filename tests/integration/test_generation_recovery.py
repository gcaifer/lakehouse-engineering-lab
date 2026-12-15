import os
import subprocess
import sys
from dataclasses import replace
from uuid import UUID, uuid4

import pytest

from lakehouse_lab.delivery import FileIntegrityError, verify_batch
from lakehouse_lab.generation import (
    AnomalyConfig,
    GenerationConfig,
    coordinator,
    execute_generation,
    local_storage,
    publication,
    serialization,
    state_store,
)
from lakehouse_lab.generation.state import ReservationConfig, StateError
from lakehouse_lab.generation.state_store import StateStore


@pytest.fixture
def source(tmp_path):
    config = GenerationConfig(trials=1, genotypes_per_trial=2, replications=1)
    roots = dict(
        state_root=tmp_path / "state",
        staging_root=tmp_path / "stage",
        output_root=tmp_path / "out",
    )
    store = StateStore(roots["state_root"], config.source_system)
    store.initialize(config)
    return (
        store,
        ReservationConfig(
            config,
            anomalies=AnomalyConfig(
                enabled=True, invalid_category=0.2, duplicate_record=0.125
            ),
        ),
        roots,
    )


@pytest.mark.parametrize(
    "boundary",
    [
        "reservation",
        "generation",
        "staging",
        "preparation",
        "partial",
        "all_parts",
        "control",
        "verification",
        "before_replace",
        "after_replace",
    ],
)
def test_recover_at_each_boundary(source, monkeypatch, boundary):
    store, settings, roots = source
    key = uuid4()

    def stop(*args, **kwargs):
        raise OSError("simulated interruption")

    def interrupt_after(module, name, count=1):
        original = getattr(module, name)
        calls = 0

        def interrupted(*args, **kwargs):
            nonlocal calls
            result = original(*args, **kwargs)
            calls += 1
            if calls == count:
                stop()
            return result

        patch.setattr(module, name, interrupted)

    with monkeypatch.context() as patch:
        if boundary == "reservation":
            patch.setattr(coordinator, "generate_reserved_dataset", stop)
        elif boundary == "generation":
            patch.setattr(coordinator, "inject_anomalies", stop)
        elif boundary == "staging":
            interrupt_after(serialization, "_write_part", 2)
        elif boundary == "preparation":
            patch.setattr(local_storage.LocalBatchPublisher, "publish", stop)
        elif boundary in ("partial", "all_parts", "control"):
            # One staging manifest, eight installed CSVs, then the control file.
            interrupt_after(
                publication,
                "_install",
                {"partial": 4, "all_parts": 9, "control": 10}[boundary],
            )
        elif boundary == "verification":
            patch.setattr(local_storage.LocalBatchPublisher, "verify", stop)
        else:
            original = state_store.os.replace

            def interrupted_replace(src, dst):
                # Reservation and completion use the same atomic primitive.
                if store.load()[0].pending_request:
                    if boundary == "after_replace":
                        original(src, dst)
                    stop()
                original(src, dst)

            patch.setattr(state_store.os, "replace", interrupted_replace)
        with pytest.raises(OSError, match="simulated"):
            execute_generation(key, settings, **roots)

    state, _ = store.load()
    pending = state.pending_request
    if boundary == "after_replace":
        assert pending is None and state.revision == 1
    else:
        assert pending.request_id == key and state.revision == 0
        assert state.next_identifiers == pending.identifiers.start
        with pytest.raises(StateError, match="pending"):
            execute_generation(uuid4(), settings, **roots)
        with pytest.raises(StateError, match="pending"):
            execute_generation(key, replace(settings, rows_per_file=5), **roots)
    existing = {
        p: (p.stat().st_ino, p.read_bytes())
        for p in roots["output_root"].rglob("*")
        if p.is_file()
    }
    result = execute_generation(key, settings, **roots)
    assert result.status == ("already_completed" if not pending else "resumed")
    for path, identity in existing.items():
        assert (path.stat().st_ino, path.read_bytes()) == identity
    final, _ = store.load()
    (entry,) = final.completed_requests
    assert entry.batch_id == result.batch_id
    assert final.revision == result.revision == 1 and final.pending_request is None
    if pending:
        assert (entry.batch_id, entry.generated_at, entry.identifiers) == (
            pending.batch_id,
            pending.generated_at,
            pending.identifiers,
        )
    assert final.next_identifiers.observation == 9
    assert verify_batch(result.manifest_path, roots["output_root"]).record_count == 125
    assert len(list(roots["output_root"].rglob("*.csv"))) == 8
    assert len(list(roots["output_root"].rglob("*.json"))) == 1


def test_pending_delivery_corruption_blocks_completion(source, monkeypatch):
    store, settings, roots = source
    key = uuid4()

    def corrupt(path, root):
        next((root / "published").rglob("*.csv")).write_bytes(b"corrupt")
        return verify_batch(path, root)

    with monkeypatch.context() as patch:
        patch.setattr(local_storage, "verify_batch", corrupt)
        with pytest.raises(FileIntegrityError):
            execute_generation(key, settings, **roots)
    pending = store.load()[0]
    with pytest.raises(FileIntegrityError):
        execute_generation(key, settings, **roots)
    assert store.load()[0] == pending and pending.revision == 0


@pytest.mark.parametrize("exit_at", ["publish", "verify"])
def test_incremental_retry_after_process_exit(source, exit_at):
    store, settings, roots = source
    execute_generation(UUID(int=1), settings, **roots)
    script = """
import os, sys
from uuid import UUID
from lakehouse_lab.generation import (
    AnomalyConfig, GenerationConfig, execute_generation,
)
from lakehouse_lab.generation.local_storage import LocalBatchPublisher
from lakehouse_lab.generation.state import ReservationConfig

if sys.argv[1] != "resume":
    setattr(LocalBatchPublisher, sys.argv[1], lambda *args, **kwargs: os._exit(77))
result = execute_generation(
    UUID(int=2),
    ReservationConfig(
        GenerationConfig(trials=1,genotypes_per_trial=2,replications=1),
        mode="incremental",
        anomalies=AnomalyConfig(enabled=True,duplicate_record=.125,broken_reference=.125),
    ),
    state_root=sys.argv[2], staging_root=sys.argv[3], output_root=sys.argv[4],
)
print(result.status, result.record_count, result.revision, result.batch_id)
"""

    def run(phase, seed):
        return subprocess.run(
            [sys.executable, "-c", script, phase, *roots.values()],
            env=dict(os.environ, PYTHONHASHSEED=seed),
            capture_output=True,
            text=True,
            timeout=20,
        )

    interrupted = run(exit_at, "42")
    assert interrupted.returncode == 77, interrupted.stderr
    state, _ = store.load()
    assert state.revision == 1
    pending = state.pending_request
    control = roots["output_root"] / "control" / f"{pending.batch_id}.json"
    assert control.exists() == (exit_at == "verify")
    result = run("resume", "101")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == f"resumed 12 2 {pending.batch_id}"
    attempts = list(
        (roots["staging_root"] / str(pending.request_id)).rglob("manifest.json")
    )
    assert len(attempts) == 2 and attempts[0].read_bytes() == attempts[1].read_bytes()
    assert store.load()[0].next_identifiers.observation == 17
