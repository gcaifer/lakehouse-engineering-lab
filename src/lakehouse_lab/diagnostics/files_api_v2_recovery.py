"""Local Files API v2 fault simulation with a separate, read-only verifier."""

import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from urllib.request import Request
from uuid import UUID

from lakehouse_lab.delivery import (
    DeliveryError,
    FileIntegrityError,
    PublicationConflictError,
)
from lakehouse_lab.delivery.validation import checked_path, verify_file
from lakehouse_lab.generation import PreparedBatch

from .files_api import Incomplete, _digest, _staged_bytes, _store_body, _verify
from .filesystem import _prepare_fixture, _read, _suite, _validate_root

_BASE = "https://files.invalid/api/2.0/fs/files/Volumes/local/metadata/diagnostic/"
_QUERY = "?overwrite=false"
# Every case gets its own root. This key and the fixed fixture inputs survive restart.
_KEY = UUID(int=17)
_MARKER = f"control/{_KEY}.json"


def _request(relative: str, data: bytes | None = None) -> Request:
    if data is None:
        return Request(
            _BASE + relative, method="GET", headers={"Cache-Control": "no-cache"}
        )
    return Request(
        _BASE + relative + _QUERY,
        data=data,
        method="PUT",
        headers={
            "Content-Length": str(len(data)),
            "Content-Type": "application/octet-stream",
        },
    )


def _destination(root: Path, request: Request) -> Path:
    """Validate the simulated wire request before mapping it to local storage."""
    url = request.full_url
    if not url.startswith(_BASE):
        raise ValueError("Invalid diagnostic origin")
    relative = url.removeprefix(_BASE)
    if request.get_method() == "PUT":
        if (
            not relative.endswith(_QUERY)
            or request.has_header("If-none-match")
            or not isinstance(request.data, bytes)
            or request.get_header("Content-length") != str(len(request.data))
            or request.get_header("Content-type") != "application/octet-stream"
        ):
            raise ValueError("Invalid create-only PUT")
        relative = relative.removesuffix(_QUERY)
    elif request.get_method() != "GET" or request.data is not None:
        raise ValueError("Invalid read request")
    if not relative or any(c in relative for c in "?#%"):
        raise ValueError("Unexpected query or encoded path")
    return checked_path(root, relative)


def _remaining(deadline: float) -> float:
    seconds = deadline - perf_counter()
    if seconds <= 0:
        raise TimeoutError("Diagnostic budget exhausted")
    return seconds


class _LostResponse(TimeoutError):
    """Only raised after the simulated receiver commits all bytes."""


class _ReadTimeout(TimeoutError):
    """Distinguish a deliberately failed read from an exhausted probe budget."""


class _ReadDenied(PermissionError):
    """A simulated denial must not hide an actual filesystem permission failure."""


class _UnexpectedResponse(FileIntegrityError):
    """The response cannot establish either creation or a duplicate."""


@dataclass
class _Receiver:
    """Local storage and a single optional fault at one exact relative path."""

    root: Path
    deadline: float
    target: str = ""
    fault: str = ""
    policy: Incomplete = "discard"
    cut: int | None = None
    observe: Callable[[int], None] | None = None
    puts: list[str] = field(default_factory=list, init=False)

    def get(self, relative: str) -> bytes | None:
        _remaining(self.deadline)
        path = _destination(self.root, _request(relative))
        if relative == self.target:
            if self.fault == "denied_read":
                raise _ReadDenied("Simulated read denial")
            if self.fault == "read_timeout":
                raise _ReadTimeout("Simulated read timeout")
        try:
            return _read(path)
        except FileNotFoundError:
            return None

    def put(self, relative: str, data: bytes) -> tuple[int, str | None]:
        _remaining(self.deadline)
        path = _destination(self.root, _request(relative, data))
        self.puts.append(relative)
        fault = self.fault if relative == self.target else ""
        if fault == "ambiguous_409":
            return 409, "unclassified"
        created = _store_body(
            path,
            data,
            cut=self.cut if relative == self.target else None,
            incomplete=self.policy,
            observe=self.observe,
        )
        if not created:
            return 409, "already_exists"
        if fault == "lost_response":
            raise _LostResponse("Simulated lost acknowledgement")
        return 204, None


def _install(store: _Receiver, relative: str, data: bytes) -> None:
    response = store.put(relative, data)
    if response not in ((204, None), (409, "already_exists")):
        raise _UnexpectedResponse("Unexpected upload response")
    if store.get(relative) != data:
        raise PublicationConflictError("Destination differs from prepared bytes")


def _publish(store: _Receiver, batch: PreparedBatch, digest: str) -> None:
    """Reconcile the full inventory before creating any missing part."""
    raw = _read(checked_path(batch.batch_directory, "manifest.json"))
    if (
        batch.manifest.batch_id != str(_KEY)
        or _digest(batch) != digest
        or sha256(raw).hexdigest() != digest
    ):
        raise FileIntegrityError("Changed manifest")
    marker = store.get(_MARKER)
    if marker is not None and marker != raw:
        raise PublicationConflictError("Invalid completion manifest")

    missing = []
    for entry in batch.manifest.files:
        data = _staged_bytes(batch, entry)
        if sha256(data).hexdigest() != entry.sha256:
            raise FileIntegrityError("Changed staged CSV")
        existing = store.get(entry.path)
        if existing is None and marker is None:
            missing.append((entry.path, data))
        elif existing != data:
            raise PublicationConflictError("Missing or conflicting CSV")

    for relative, data in missing:
        _install(store, relative, data)
    for entry in batch.manifest.files:
        verify_file(checked_path(store.root, entry.path), entry, batch.manifest)
    if marker is None:
        _install(store, _MARKER, raw)


def _reader_main() -> None:
    """The isolated child receives no staging input or writer objects."""

    def deny_socket(event: str, args: tuple) -> None:
        if event == "socket.__new__":
            raise PermissionError("The diagnostic reader is offline")

    sys.addaudithook(deny_socket)
    root, key, digest = json.load(sys.stdin)
    try:
        accepted = _verify(Path(root), UUID(key), digest)
    except DeliveryError:
        accepted = False
    print("accepted" if accepted else "rejected")


def _reader(root: Path, digest: str, deadline: float, *, key: UUID = _KEY) -> str:
    process = subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            "-m",
            "lakehouse_lab.diagnostics.files_api_v2_recovery",
        ],
        input=json.dumps([str(root), str(key), digest]),
        capture_output=True,
        text=True,
        env={},
        timeout=min(5, _remaining(deadline)),
        check=True,
    )
    _remaining(deadline)
    if process.stderr or process.stdout not in ("accepted\n", "rejected\n"):
        raise ValueError("Invalid reader response")
    return process.stdout.strip()


def _observe(store: _Receiver, digest: str, original: bytes) -> dict:
    """Keep the raw target observation separate from the batch verdict."""
    path = checked_path(store.root, store.target)
    try:
        data = _read(path)
    except FileNotFoundError:
        observation = dict(state="absent", length=None, sha256=None)
    else:
        state = "different"
        if data == original:
            state = "complete"
        elif data and original.startswith(data):
            state = "prefix"
        observation = dict(
            state=state, length=len(data), sha256=sha256(data).hexdigest()
        )
    observation["reader"] = _reader(store.root, digest, store.deadline)
    return observation


def _snapshot(root: Path) -> dict:
    return {
        p: (p.stat().st_dev, p.stat().st_ino, _read(p))
        for p in root.rglob("*")
        if p.is_file()
    }


def _restart(store: _Receiver, digest: str) -> None:
    """Regenerate from the fixed inputs using only the original trusted digest."""
    with TemporaryDirectory() as staging:
        _publish(store, _prepare_fixture(staging, _KEY), digest)


def _interrupt(
    root: Path, case: str, policy: Incomplete, deadline: float, evidence: dict
) -> tuple[_Receiver, str, bytes]:
    """Keep the observations and trusted digest outside the initial staging tree."""
    lost = case.startswith("lost_")
    csv = case in ("csv", "lost_csv")
    with TemporaryDirectory() as staging:
        batch = _prepare_fixture(staging, _KEY)
        digest = _digest(batch)
        last = batch.manifest.files[-1]
        target = last.path if csv else _MARKER
        original = _staged_bytes(batch, last) if csv else batch.manifest.to_bytes()
        initial = _Receiver(root, deadline, target)
        evidence["declared"] = len(original)
        if lost:
            initial.fault = "lost_response"
        else:
            initial.policy = policy
            initial.cut = (
                len(original) - 1 if case == "manifest_no_lf" else len(original) // 2
            )

            def pause(received: int) -> None:
                evidence["received"] = received
                evidence["during"] = _observe(initial, digest, original)

            initial.observe = pause
        try:
            _publish(initial, batch, digest)
        except ConnectionAbortedError:
            if lost:
                raise
        except _LostResponse:
            if not lost:
                raise
            evidence["received"] = len(original)
        else:
            raise FileIntegrityError("Fault was not reached")
        evidence["initial_puts"] = len(initial.puts)
        initial.observe = None
    return initial, digest, original


def _transfer(
    root: Path, case: str, policy: Incomplete, deadline: float, evidence: dict
) -> bool:
    """Discard the first writer and regenerate before reconciling the same paths."""
    initial, digest, original = _interrupt(root, case, policy, deadline, evidence)
    target = initial.target
    lost = case.startswith("lost_")
    csv = target != _MARKER

    evidence["after"] = _observe(initial, digest, original)
    before = _snapshot(root)
    recovery = _Receiver(root, deadline, target)
    try:
        _restart(recovery, digest)
    except PublicationConflictError:
        evidence["recovery"] = "blocked"
    else:
        evidence["recovery"] = "created" if target in recovery.puts else "reused"
    evidence["recovery_puts"] = len(recovery.puts)
    evidence["target_puts"] = initial.puts.count(target) + recovery.puts.count(target)
    evidence["final"] = _observe(recovery, digest, original)
    after = _snapshot(root)
    if evidence["recovery"] == "blocked":
        evidence["preserved"] = before == after
        return False

    evidence["preserved"] = before.items() <= after.items()
    replay = _Receiver(root, deadline)
    _restart(replay, digest)
    evidence["replay_puts"] = len(replay.puts)
    evidence["preserved"] &= _snapshot(root) == after
    final = evidence["final"]
    if lost:
        safe = evidence["after"]["state"] == "complete" and (
            evidence["after"]["reader"] == ("rejected" if csv else "accepted")
        )
    else:
        safe = evidence["received"] == initial.cut and all(
            evidence[stage]["state"] == "absent"
            and evidence[stage]["reader"] == "rejected"
            for stage in ("during", "after")
        )
    expected_puts = [] if lost else [target]
    if csv:
        expected_puts.append(_MARKER)
    return (
        safe
        and final["state"] == "complete"
        and final["reader"] == "accepted"
        and evidence["preserved"]
        and len(after) == 9
        and evidence["target_puts"] == (1 if lost else 2)
        and recovery.puts == expected_puts
        and not replay.puts
    )


def _control(root: Path, case: str, deadline: float, evidence: dict) -> bool:
    """A control passes only if the injected error is detected without repair."""
    with TemporaryDirectory() as staging:
        batch = _prepare_fixture(staging, _KEY)
        digest = _digest(batch)
        last = batch.manifest.files[-1]
        target = _MARKER if case in ("short_source", "short_body") else last.path
        original = (
            batch.manifest.to_bytes()
            if target == _MARKER
            else _staged_bytes(batch, last)
        )
        store = _Receiver(root, deadline, target, fault=case)
        if case == "ambiguous_409":
            for entry in batch.manifest.files[:-1]:
                _store_body(checked_path(root, entry.path), _staged_bytes(batch, entry))
        if case == "corruption":
            _store_body(checked_path(root, target), b"!" + original[1:])
        if case == "short_source":
            (batch.batch_directory / "manifest.json").write_bytes(original[:-1])
            evidence.update(
                expected_length=len(original), source_length=len(original) - 1
            )
        if case == "short_body":
            # Bypass the writer to isolate a complete request with a bad source.
            for entry in batch.manifest.files:
                _install(store, entry.path, _staged_bytes(batch, entry))
            shortened = original[:-1]
            evidence.update(declared=len(shortened), received=len(shortened))
            evidence["http_status"], _ = store.put(target, shortened)
        else:
            before = _snapshot(root)
            expected = {
                "short_source": FileIntegrityError,
                "corruption": PublicationConflictError,
                "ambiguous_409": _UnexpectedResponse,
                "denied_read": _ReadDenied,
                "read_timeout": _ReadTimeout,
            }
            try:
                _publish(store, batch, digest)
            except expected[case]:
                evidence["recovery"] = "stopped"
            else:
                evidence["recovery"] = "unexpected_success"
            evidence["preserved"] = before == _snapshot(root)
    evidence["initial_puts"] = len(store.puts)
    evidence["target_puts"] = store.puts.count(target)
    evidence["final"] = _observe(store, digest, original)
    if case == "short_body":
        evidence["recovery"] = "reader_" + evidence["final"]["reader"]
        return (
            evidence["http_status"] == 204
            and store.puts.count(target) == 1
            and evidence["final"]["state"] == "prefix"
            and evidence["final"]["reader"] == "rejected"
        )
    return (
        evidence["recovery"] == "stopped"
        and evidence["preserved"]
        and evidence["final"]["reader"] == "rejected"
        and len(store.puts) == int(case == "ambiguous_409")
    )


def run_files_api_v2_recovery(*, budget_seconds: float = 60) -> dict:
    """Run the offline v2 recovery matrix. Unsafe receiver policies yield FAIL."""
    suite = _suite(budget_seconds)
    observations = {}

    def run(case: str, policy: Incomplete | None = None) -> None:
        name = f"{case}_{policy}" if policy else case
        evidence = observations[name] = {}

        def probe() -> bool:
            with TemporaryDirectory() as directory:
                root = Path(directory)
                _validate_root(root, "local", _KEY)
                if policy or case.startswith("lost_"):
                    passed = _transfer(
                        root, case, policy or "discard", suite.deadline, evidence
                    )
                else:
                    passed = _control(root, case, suite.deadline, evidence)
            _remaining(suite.deadline)
            return passed

        suite.check(f"V2-{len(observations):02}", name, probe)

    for policy in ("discard", "retain", "expose"):
        for case in ("csv", "manifest", "manifest_no_lf"):
            run(case, policy)
    for case in (
        "lost_csv",
        "lost_manifest",
        "short_source",
        "short_body",
        "corruption",
        "ambiguous_409",
        "denied_read",
        "read_timeout",
    ):
        run(case)
    return dict(
        transport="simulated",
        api_version="v2",
        observations=observations,
        results=[asdict(result) for result in suite.results.values()],
    )


if __name__ == "__main__":
    _reader_main()
