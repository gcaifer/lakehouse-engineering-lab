import json
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.fixture
def cli_run(tmp_path):
    executable = Path(sys.executable).with_name("lakehouse-lab")

    def run(*args, code=0):
        process = subprocess.run(
            [executable, *args, "--output-format", "json", "--log-format", "json"],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert process.returncode == code, process.stderr
        assert str(tmp_path) not in process.stderr
        events = [json.loads(line) for line in process.stderr.splitlines()]
        if code:
            assert process.stdout == "" and events[-1]["exit_code"] == code
            return events[-1]
        result = json.loads(process.stdout)
        assert events[-1]["status"] == result["status"]
        assert events[-1]["duration_ms"] >= 0
        return result

    return run
