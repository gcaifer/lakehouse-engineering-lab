"""Three isolated roles for the single-writer Files API v2 recovery diagnostic."""

from collections.abc import Callable
from functools import partial
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import UUID

from lakehouse_lab.delivery import DeliveryError, read_manifest
from lakehouse_lab.delivery.validation import checked_path

from .files_api import _verify
from .files_api_recovery_http import Files, Uncertain, Unsafe, Withheld
from .files_api_recovery_plan import CUTS, SIZES, Case, fixture, parse_run
from .files_api_runtime import run_in_workspace


def _regenerate(case: Case) -> dict[str, bytes]:
    files = fixture(case.batch)
    if sha256(files[case.marker]).hexdigest() != case.digest:
        raise Uncertain("fixture_drift")
    return files


def _read_batch(store: Files, case: Case, raw: bytes | None) -> bool:
    """Follow paths only from a digest-pinned marker. Never consult writer staging."""
    if raw is None:
        return False
    if len(raw) != SIZES[-1] or sha256(raw).hexdigest() != case.digest:
        return False
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        marker = checked_path(root, case.marker)
        marker.parent.mkdir()
        marker.write_bytes(raw)
        try:
            manifest = read_manifest(marker)
            if (
                manifest.batch_id != str(case.batch)
                or manifest.mode != "initial"
                or len(manifest.files) != len(SIZES) - 1
            ):
                return False
            for index, entry in enumerate(manifest.files):
                path = checked_path(root, entry.path)
                data = store.get(entry.path, control_verified=index > 0)
                if (
                    data is None
                    or len(data) != SIZES[index]
                    or sha256(data).hexdigest() != entry.sha256
                ):
                    return False
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data)
            return _verify(root, case.batch, case.digest)
        except DeliveryError:
            return False


def _check(
    store: Files,
    path: str,
    expected: bytes,
    *,
    control_verified: bool = False,
) -> None:
    if store.get(path, control_verified=control_verified) != expected:
        raise Unsafe("changed_bytes")


def _state(data: bytes | None, expected: bytes) -> str:
    if data is None:
        return "absent"
    if data == expected:
        return "complete"
    if data and expected.startswith(data):
        return "prefix"
    return "different"


def _observe(
    store: Files,
    case: Case,
    files: dict[str, bytes],
    samples: list,
    checkpoint: str,
    *,
    full: bool = False,
) -> list[str]:
    """Compare the target and reader independently, then reconcile the inventory."""
    parts = list(files)[:-1]
    target = parts[-1] if case.name.startswith("csv_") else case.marker
    _check(store, parts[0], files[parts[0]])
    data = store.get(target, control_verified=True)
    raw = (
        data if target == case.marker else store.get(case.marker, control_verified=True)
    )
    state = _state(data, files[target])
    accepted = _read_batch(store, case, raw)
    samples.append(
        dict(
            checkpoint=checkpoint,
            state=state,
            digest_match=state == "complete",
            marker=_state(raw, files[case.marker]),
            accepted=accepted,
        )
    )
    if state in ("prefix", "different"):
        raise Unsafe("target_state")
    if accepted != (raw is not None) or (accepted and data is None):
        raise Unsafe("reader_state")
    # Only these two destinations can ever be missing. The reader has already
    # checked every part if it accepted a marker.
    missing = []
    if target != case.marker and data is None:
        missing.append(target)
    if raw is None:
        missing.append(case.marker)
    if not accepted and checkpoint != "paused":
        for path in parts[1:]:
            if path != target:
                _check(store, path, files[path], control_verified=True)
    if not full:
        expected = {"csv_half": 2, "manifest_ack": 0}.get(case.name, 1)
        if len(missing) != expected or (accepted and case.name != "manifest_ack"):
            raise Unsafe("unexpected_inventory")
    return missing


def _inject(store: Files, case: Case, samples: list) -> None:
    files = _regenerate(case)
    paths = list(files)
    target = paths[-2] if case.name.startswith("csv_") else case.marker
    store.prepare(files)
    store.arm(paths[: paths.index(target) + 1])
    for path, data in files.items():
        if path == case.marker:
            for part in paths[:-1]:
                _check(store, part, files[part])
        if path != target:
            store.put(path, data)
            _check(store, path, data)
            continue
        if case.name in CUTS:
            store.put(
                path,
                data,
                cut=CUTS[case.name],
                observe=partial(_observe, store, case, files, samples, "paused"),
            )
            _observe(store, case, files, samples, "closed")
        else:
            try:
                store.put(path, data, withhold=True)
            except Withheld:
                _observe(store, case, files, samples, "ack_withheld")
            else:
                raise Uncertain("injection")
        return


def _recover(store: Files, case: Case, samples: list) -> None:
    files = _regenerate(case)
    missing = _observe(store, case, files, samples, "restart")
    store.arm(missing)
    for path in missing:
        if path == case.marker:
            for part in list(files)[:-1]:
                _check(store, part, files[part])
            if store.get(case.marker, control_verified=True) is not None:
                raise Unsafe("unexpected_marker")
        store.put(path, files[path])
        _check(store, path, files[path])
    del files
    planned = _observe(store, case, _regenerate(case), samples, "replay", full=True)
    if planned:
        raise Unsafe("replay_writes")


def _verify_only(store: Files, case: Case, samples: list) -> None:
    raw = store.get(case.marker)
    accepted = _read_batch(store, case, raw)
    samples.append(
        dict(
            checkpoint="independent",
            accepted=accepted,
            digest_match=raw is not None and sha256(raw).hexdigest() == case.digest,
        )
    )
    if not accepted:
        raise Unsafe("reader_state")


def _run(
    experiment: UUID,
    role: str,
    cases: tuple[Case, ...],
    *,
    workspace_url: str,
    authorize: Callable[[], str],
) -> dict:
    start = monotonic()
    results = []
    status = "passed"
    for case in cases:
        store = Files(workspace_url, authorize, start + 240, experiment, case, role)
        samples = []
        category = None
        try:
            {"inject": _inject, "recover": _recover, "verify": _verify_only}[role](
                store, case, samples
            )
            store.remaining()
        except Unsafe as error:
            status, category = "failed", str(error)
        except Uncertain as error:
            status, category = "inconclusive", str(error)
        except Exception:
            # Drop exception details, response bodies, filenames and credentials.
            status, category = "inconclusive", "unavailable"
        results.append(
            dict(
                case=case.name,
                samples=samples,
                counts=store.counts,
                http_statuses=store.statuses,
                error_category=category,
            )
        )
        if status != "passed":
            break
    return dict(
        status=status,
        role=role,
        results=results,
        duration_ms=round((monotonic() - start) * 1000),
    )


def run_recovery(spec: str, checksum: str) -> dict:
    """Validate notebook parameters before allowing runtime SDK initialization."""
    run = parse_run(spec, checksum)
    result = run_in_workspace(
        partial(_run, *run),
        require_volume_owner=True,
        use_workspace_host=True,
    )
    if result.pop("owner_match", False) is not True or "results" not in result:
        return {"status": "inconclusive", "error_category": "runtime_guard"}
    return result
