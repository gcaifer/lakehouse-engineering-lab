"""Prepare a private, reproducible experiment plan and one bounded Jobs request."""

import json
import re
from dataclasses import asdict, dataclass
from hashlib import sha256
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from .files_api import _staged_bytes
from .files_api_submission import _one_time_submission
from .filesystem import _fixture_config, _prepare_fixture

GROUPS = {
    "pilot": ("csv_half",),
    "follow_up": ("manifest_half", "manifest_lf", "csv_ack", "manifest_ack"),
}
ROLES = ("inject", "recover", "verify")
CUTS = {"csv_half": 111, "manifest_half": 1268, "manifest_lf": 2535}
SIZES = (138, 171, 176, 555, 188, 186, 451, 222, 2536)
_CASES = GROUPS["pilot"] + GROUPS["follow_up"]
_RUNS = tuple(f"{group}_{role}" for group in GROUPS for role in ROLES)


def _key(value: str) -> UUID:
    key = UUID(value)
    if key.version != 4 or str(key) != value:
        raise ValueError("Expected a canonical UUID4")
    return key


def _digest(value: str) -> str:
    if not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("Invalid SHA-256")
    return value


def _json(payload: dict) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


@dataclass(frozen=True)
class Case:
    name: str
    batch: UUID
    digest: str

    @property
    def marker(self) -> str:
        return f"control/{self.batch}.json"


def fixture(key: UUID) -> dict[str, bytes]:
    """Read the nine pinned objects in publication order, then remove staging."""
    with TemporaryDirectory() as staging:
        batch = _prepare_fixture(staging, key)
        files = {}
        for entry in batch.manifest.files:
            data = _staged_bytes(batch, entry)
            if sha256(data).hexdigest() != entry.sha256:
                raise ValueError("Changed staged CSV")
            files[entry.path] = data
        raw = batch.manifest.to_bytes()
        if batch.manifest.batch_id != str(key) or not raw.endswith(b"\n"):
            raise ValueError("Changed fixture identity or framing")
        files[f"control/{key}.json"] = raw
        if tuple(map(len, files.values())) != SIZES:
            raise ValueError("Unexpected fixture sizes")
        return files


def _plan(revision: str, wheel: str, notebook: str, ids: list[str]) -> dict:
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("Invalid revision")
    if len(ids) != 1 + len(_CASES) + len(_RUNS) or len(set(ids)) != len(ids):
        raise ValueError("Expected distinct UUIDs")
    experiment, *keys = map(_key, ids)
    cases = {}
    for name, key in zip(_CASES, keys[: len(_CASES)], strict=True):
        files = fixture(key)
        config = asdict(_fixture_config(key))
        config["batch_id"] = str(key)
        config["generated_at"] = config["generated_at"].strftime("%Y-%m-%dT%H:%M:%SZ")
        cases[name] = {
            "config": config,
            "cut": CUTS.get(name),
            "inventory": [
                dict(path=path, size=len(data), sha256=sha256(data).hexdigest())
                for path, data in files.items()
            ],
        }
    return {
        "revision": revision,
        "wheel_sha256": _digest(wheel),
        "notebook_sha256": _digest(notebook),
        "experiment": str(experiment),
        "cases": cases,
        "submissions": dict(zip(_RUNS, ids[-len(_RUNS) :], strict=True)),
    }


def prepare_recovery_plan(
    *, revision: str, wheel_sha256: str, notebook_sha256: str
) -> bytes:
    """Generate once offline. Retain the exact bytes and a separate trusted digest."""
    ids = [str(uuid4()) for _ in range(1 + len(_CASES) + len(_RUNS))]
    return _json(_plan(revision, wheel_sha256, notebook_sha256, ids)).encode()


def parse_run(spec: str, checksum: str) -> tuple[UUID, str, tuple[Case, ...]]:
    """Validate a compact, path-free notebook request before SDK setup."""
    if len(spec) > 1024 or sha256(spec.encode()).hexdigest() != checksum:
        raise ValueError("Unverified run parameters")
    data = json.loads(spec)
    if set(data) != {"experiment", "group", "role", "cases"} or _json(data) != spec:
        raise ValueError("Malformed run parameters")
    if data["group"] not in GROUPS or not isinstance(data["cases"], dict):
        raise ValueError("Invalid run group")
    names = GROUPS[data["group"]]
    if data["role"] not in ROLES or set(data["cases"]) != set(names):
        raise ValueError("Unknown role or cases")
    experiment = _key(data["experiment"])
    cases = []
    for name in names:
        if not isinstance(data["cases"][name], list):
            raise ValueError("Invalid case parameters")
        batch, digest = data["cases"][name]
        cases.append(Case(name, _key(batch), _digest(digest)))
    if len({experiment, *(case.batch for case in cases)}) != len(cases) + 1:
        raise ValueError("Duplicate UUID")
    return experiment, data["role"], tuple(cases)


def build_recovery_submission(
    *, artifact_directory: str, plan: bytes, expected_sha256: str, group: str, role: str
) -> dict:
    """Build only. A second build of the same role retains its idempotency token."""
    if group not in GROUPS or role not in ROLES:
        raise ValueError("Unknown recovery group or role")
    if len(plan) > 32768 or sha256(plan).hexdigest() != expected_sha256:
        raise ValueError("Plan digest mismatch")
    try:
        data = json.loads(plan)
        cases = data["cases"]
        ids = [data["experiment"]]
        ids.extend(cases[name]["config"]["batch_id"] for name in _CASES)
        ids.extend(data["submissions"][run] for run in _RUNS)
        rebuilt = _plan(
            data["revision"], data["wheel_sha256"], data["notebook_sha256"], ids
        )
        if _json(rebuilt).encode() != plan:
            raise ValueError("Plan differs from local regeneration")
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
        raise ValueError("Invalid private recovery plan") from None

    spec = _json(
        {
            "experiment": data["experiment"],
            "group": group,
            "role": role,
            "cases": {
                name: [
                    cases[name]["config"]["batch_id"],
                    cases[name]["inventory"][-1]["sha256"],
                ]
                for name in GROUPS[group]
            },
        }
    )
    checksum = sha256(spec.encode()).hexdigest()
    parse_run(spec, checksum)
    return _one_time_submission(
        artifact_directory=artifact_directory,
        folder_pattern=f"files-api-v2-recovery-{data['revision'][:12]}",
        submission_id=_key(data["submissions"][f"{group}_{role}"]),
        task_key="files_api_v2_recovery",
        notebook="06_files_api_v2_recovery",
        parameters={"mode": "guarded_recovery_v2", "spec": spec, "checksum": checksum},
        run_name=f"Files API v2 recovery {group} {role}",
    )
