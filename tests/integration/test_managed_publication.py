import json
import subprocess
import sys
from hashlib import sha256
from uuid import UUID

import pytest

from lakehouse_lab.delivery import PublicationConflictError, verify_batch
from lakehouse_lab.diagnostics import managed_publication as experiment

KEY = UUID(int=18)


def test_local_observations_and_independent_verifier(tmp_path):
    report = experiment.run_publication_experiment(tmp_path, experiment_id=KEY)
    folder = experiment._directory(tmp_path, KEY)
    raw = (folder / "report.json").read_bytes()
    assert sha256(raw).hexdigest() == report["report_sha256"]
    assert str(tmp_path) not in json.dumps(report)
    results = report["results"]
    assert len(results) == 18
    # The probe must expose unsafe semantics even though this test passes.
    failed = {
        "PUB-05",
        "PUB-10",
        "PUB-10B",
        "PUB-04-R",
        "PUB-09-R",
        "PUB-09B-R",
        "PUB-09B-V",
    }
    assert {r["test_id"] for r in results if r["status"] == "FAIL"} == failed
    assert all(r["status"] in ("PASS", "FAIL") for r in results)
    observations = report["observations"]
    for name in ("csv", "manifest", "manifest_no_lf"):
        assert observations[name]["retry"] == "blocked"
        for phase in ("during", "after"):
            assert observations[name][phase]["bytes"] == "prefix"
            if name == "manifest":
                assert observations[name][phase]["reader"] == "rejected"
            if name == "manifest_no_lf":
                assert observations[name][phase]["reader"] == "accepted"
    assert not (folder / "csv" / "control").exists()
    complete = folder / "complete"
    control = f"control/{KEY}.json"
    marker = (complete / control).read_bytes()
    assert (folder / "manifest" / control).read_bytes() == marker[: len(marker) // 2]
    assert (folder / "manifest_no_lf" / control).read_bytes() == marker[:-1]
    first = verify_batch(complete / control, complete).files[0]
    data = (complete / first.path).read_bytes()
    assert (folder / "csv" / first.path).read_bytes() == data[: len(data) // 2]

    def snapshot():
        return {p: p.read_bytes() for p in folder.rglob("*") if p.is_file()}

    before = snapshot()
    script = """
from pathlib import Path
from uuid import UUID
import json, sys
from lakehouse_lab.diagnostics.managed_publication import verify_publication_experiment
print(json.dumps(verify_publication_experiment(
    Path.cwd(), experiment_id=UUID(sys.argv[1]), report_sha256=sys.argv[2]
)))
"""
    output = subprocess.check_output(
        [sys.executable, "-I", "-c", script, str(KEY), report["report_sha256"]],
        cwd=tmp_path,
        text=True,
        timeout=15,
    )
    check = json.loads(output)
    assert check["test_id"] == "PUB-12" and check["status"] == "PASS"
    assert snapshot() == before


@pytest.mark.parametrize("case", ["csv", "manifest", "manifest_no_lf"])
def test_abrupt_exit_after_flush_leaves_an_immutable_prefix(tmp_path, case):
    # Exit at the first observation, before the writer closes its file handle.
    script = """
import os, sys
from pathlib import Path
from uuid import UUID
from lakehouse_lab.diagnostics import managed_publication as experiment
from lakehouse_lab.diagnostics.filesystem import _prepare_fixture
case = sys.argv[1]
prepared = _prepare_fixture("stage", UUID(sys.argv[2]))
experiment._observe = lambda *args: os._exit(77)
experiment._interrupt(Path.cwd() / case, prepared,
                      marker=case != "csv", omit_lf=case == "manifest_no_lf")
"""
    run = subprocess.run(
        [sys.executable, "-I", "-c", script, case, str(KEY)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert run.returncode == 77, run.stderr
    staged = tmp_path / "stage" / str(KEY)
    if case == "csv":
        (path,) = (tmp_path / case).rglob("*.csv")
        data = (staged / path.parent.name / path.name).read_bytes()
    else:
        path = tmp_path / case / "control" / f"{KEY}.json"
        data = (staged / "manifest.json").read_bytes()
    prefix = data[:-1] if case == "manifest_no_lf" else data[: len(data) // 2]
    assert path.read_bytes() == prefix
    with pytest.raises(PublicationConflictError):
        experiment._install(path, data)
    assert path.read_bytes() == prefix
