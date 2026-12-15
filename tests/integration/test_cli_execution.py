import subprocess
import sys
from pathlib import Path
from uuid import UUID

import pytest

from lakehouse_lab import __version__


@pytest.mark.parametrize(
    "command",
    ["", "source", "source init", "source status", "generate", "verify", "--version"],
)
def test_installed_help(command, tmp_path):
    args = command.split()
    if command != "--version":
        args.append("--help")
    run = subprocess.run(
        [Path(sys.executable).with_name("lakehouse-lab"), *args],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        timeout=10,
    )
    assert run.returncode == 0 and not run.stderr
    assert (__version__ if command == "--version" else "usage:") in run.stdout
    assert not list(tmp_path.iterdir())


def test_cli_end_to_end(cli_run, tmp_path):
    assert cli_run("source", "init")["revision"] == 0
    results = []
    for key, count in ((1, 7623), (2, 1502), (3, 1514)):
        mode = "initial" if key == 1 else "incremental"
        args = [
            "generate",
            "--request-id",
            str(UUID(int=key)),
            "--mode",
            mode,
            "--rows-per-file",
            "1000",
        ]
        if key != 1:
            args.extend(["--trials", "2"])
        if key == 3:
            args.extend(["--anomaly", "duplicate_record=0.01"])
        result = cli_run(*args)
        assert result["revision"] == key and result["record_count"] == count
        assert result["status"] == "published"
        results.append(result)
        if key != 2:
            assert cli_run(*args) == result | {"status": "already_completed"}
    root = tmp_path / "data"
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    status = cli_run("source", "status")
    assert status["completed_requests"] == status["revision"] == 3
    assert status["pending_request"] is None
    assert status["next_identifiers"] == dict(
        trial="TRL0015", plot="PLT002101", observation="OBS008401"
    )
    assert before == {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    (root / "source_state").rename(tmp_path / "offline")
    (root / "staging").rename(tmp_path / "archived")
    for result in results:
        verified = cli_run("verify", "--manifest", root / result["manifest_path"])
        assert verified["verified"] and verified["batch_id"] == result["batch_id"]
    assert len(list(root.rglob("*.csv"))) == 22
    assert sum(r["record_count"] for r in results) == 10639
    damaged = next(root.rglob("*.csv"))
    damaged.write_bytes(b"corrupt")
    cli_run(
        "verify",
        "--manifest",
        root / "control" / f"{damaged.parent.parent.name}.json",
        code=5,
    )


def test_exit_codes(cli_run, tmp_path):
    args = ["generate", "--mode", "initial", "--request-id", str(UUID(int=4))]
    cli_run(*args, code=3)
    cli_run("source", "init")
    cli_run("source", "init", code=3)
    cli_run(*args, "--trials", "0", code=2)
    cli_run(*args, "--anomaly", "outlier=.5", code=2)
    cli_run(*args)
    cli_run(*args, "--seed", "43", code=4)
    cli_run("verify", "--manifest", "data/control/missing.json", code=5)
    cli_run(
        "generate",
        "--mode",
        "incremental",
        "--request-id",
        str(UUID(int=5)),
        "--anomaly",
        "invalid_category=0.1",
        code=2,
    )
    blocked = tmp_path / "file"
    blocked.write_text("blocked")
    cli_run("source", "init", "--state-root", blocked, code=6)
