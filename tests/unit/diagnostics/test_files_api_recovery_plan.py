"""Keep all six submissions pinned to one private offline plan."""

import json
from hashlib import sha256
from uuid import UUID

import pytest

from lakehouse_lab.diagnostics import files_api_recovery_plan as plans

FOLDER = (
    "/Users/test/lakehouse-engineering-lab/diagnostics/files-api-v2-recovery-"
    + "a" * 12
)


@pytest.fixture(scope="module")
def plan():
    return plans.prepare_recovery_plan(
        revision="a" * 40, wheel_sha256="b" * 64, notebook_sha256="c" * 64
    )


def build(plan, **changes):
    kwargs = dict(
        artifact_directory=FOLDER,
        plan=plan,
        expected_sha256=sha256(plan).hexdigest(),
        group="pilot",
        role="inject",
    )
    return plans.build_recovery_submission(**(kwargs | changes))


def test_plan_inventory_and_six_idempotent_submissions(plan):
    data = json.loads(plan)
    assert len(data["cases"]) == 5
    tokens = set()
    for group in plans.GROUPS:
        for role in plans.ROLES:
            request = build(plan, group=group, role=role)
            assert request == build(plan, group=group, role=role)
            tokens.add(request["idempotency_token"])
            (task,) = request["tasks"]
            assert task["max_retries"] == 0 and task["retry_on_timeout"] is False
            assert task["disable_auto_optimization"] is True
            assert task["timeout_seconds"] == request["timeout_seconds"] == 300
            assert "schedule" not in request
            env = request["environments"][0]["spec"]
            assert env["environment_version"] == "6"
            assert env["dependencies"][0].startswith("/Workspace" + FOLDER + "/")
            notebook = task["notebook_task"]
            assert notebook["notebook_path"] == FOLDER + "/06_files_api_v2_recovery"
            params = notebook["base_parameters"]
            assert params["execution_count"] == "{{task.execution_count}}"
            assert params["repair_count"] == "{{job.repair_count}}"
            assert params["mode"] == "guarded_recovery_v2"
            assert "published/" not in params["spec"]
            experiment, action, cases = plans.parse_run(
                params["spec"], params["checksum"]
            )
            assert str(experiment) == data["experiment"] and action == role
            assert tuple(case.name for case in cases) == plans.GROUPS[group]
            for case in cases:
                item = data["cases"][case.name]
                assert case.batch == UUID(item["config"]["batch_id"])
                assert case.digest == item["inventory"][-1]["sha256"]
                assert sum(row["size"] for row in item["inventory"]) == 4623
                assert len(item["inventory"]) == 9
    assert len(tokens) == 6


@pytest.mark.parametrize(
    "changes",
    [
        dict(role="cleanup"),
        dict(group="all"),
        dict(expected_sha256="0" * 64),
        dict(artifact_directory=FOLDER + "/../other"),
        dict(artifact_directory=FOLDER[:-1] + "b"),
    ],
)
def test_reject_unreviewed_scope(plan, changes):
    with pytest.raises(ValueError):
        build(plan, **changes)


@pytest.mark.parametrize(
    "field", ["digest", "config", "duplicate", "cut", "path", "id", "key"]
)
def test_rebuild_prevents_plan_drift_even_with_recomputed_checksum(plan, field):
    data = json.loads(plan)
    case = data["cases"]["csv_half"]
    if field == "digest":
        case["inventory"][-1]["sha256"] = "0" * 64
    elif field == "config":
        case["config"]["seed"] += 1
    elif field == "duplicate":
        data["submissions"]["pilot_verify"] = data["submissions"]["pilot_inject"]
    elif field == "cut":
        case["cut"] = 222
    elif field == "path":
        case["inventory"][0]["path"] = "../other"
    elif field == "id":
        data["experiment"] = str(UUID(int=0))
    else:
        del data["wheel_sha256"]
    with pytest.raises(ValueError, match="Invalid private"):
        build(plans._json(data).encode())


@pytest.mark.parametrize(
    "field", ["role", "group", "case", "digest", "experiment", "host"]
)
def test_reject_unknown_or_redirected_run(plan, field):
    params = build(plan)["tasks"][0]["notebook_task"]["base_parameters"]
    data = json.loads(params["spec"])
    if field == "case":
        data["cases"]["unexpected"] = data["cases"].pop("csv_half")
    elif field == "digest":
        data["cases"]["csv_half"][1] = "../file"
    elif field == "experiment":
        data["experiment"] = data["cases"]["csv_half"][0]
    else:
        data[field] = "private"
    spec = plans._json(data)
    with pytest.raises((ValueError, KeyError)):
        plans.parse_run(spec, sha256(spec.encode()).hexdigest())
