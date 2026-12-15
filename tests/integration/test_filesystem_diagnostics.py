import json
import subprocess
import sys

from lakehouse_lab import __version__
from lakehouse_lab.diagnostics import run_experiment


def test_local_baseline_and_separate_read_only_process(tmp_path):
    report = run_experiment(tmp_path, storage="local", expected_version=__version__)
    expected = {
        f"{prefix}-{i:02}"
        for prefix, count in (
            ("RT", 6),
            ("FS", 10),
            ("EX", 5),
            ("HL", 5),
            ("ST", 8),
            ("PB", 6),
        )
        for i in range(1, count + 1)
    }
    assert {r["test_id"] for r in report["results"]} == expected
    assert all(r["status"] == "PASS" for r in report["results"])
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    assert max(map(len, before.values())) <= 65536
    assert sum(map(len, before.values())) < 5 * 1024 * 1024
    script = """
from pathlib import Path
from uuid import UUID
import sys,json
from lakehouse_lab.diagnostics import verify_persistence
print(json.dumps(verify_persistence(Path.cwd(),storage="local",
    experiment_id=UUID(sys.argv[1]),report_sha256=sys.argv[2])))
"""
    run = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            script,
            report["experiment_id"],
            report["report_sha256"],
        ],
        cwd=tmp_path,
        check=True,
        text=True,
        capture_output=True,
        timeout=15,
    )
    checks = json.loads(run.stdout)
    assert [r["test_id"] for r in checks] == [f"PS-{i:02}" for i in range(1, 6)]
    assert all(r["status"] == "PASS" for r in checks)
    assert before == {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
