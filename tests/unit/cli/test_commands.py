from uuid import uuid4

import pytest

from lakehouse_lab.cli.arguments import parse_arguments
from lakehouse_lab.cli.commands import run_command
from lakehouse_lab.generation.history import ConfigurationError


def test_reuse_snapshot_dimensions_and_seed(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    init = run_command(
        parse_arguments(
            (
                "source init --seed 91 --crops 1 --locations 3 --seasons 1 "
                "--first-season-year 2022 --genotypes-per-crop 5"
            ).split()
        )
    )
    assert init["reference_counts"] == dict(
        crops=1, locations=3, seasons=1, genotypes=5, traits=4
    )
    args = [
        "generate",
        "--mode",
        "initial",
        "--request-id",
        str(uuid4()),
        "--trials",
        "1",
        "--genotypes-per-trial",
        "2",
        "--seed",
        "91",
    ]
    result = run_command(parse_arguments(args))
    assert result["record_count"] == 45
    assert result["manifest_path"] == f"control/{result['batch_id']}.json"


@pytest.mark.parametrize("options", ["--crops 3", "--first-season-year 9999"])
def test_invalid_init_is_read_only(tmp_path, options):
    args = parse_arguments(
        ["source", "init", "--state-root", str(tmp_path), *options.split()]
    )
    with pytest.raises(ConfigurationError):
        run_command(args)
    assert not list(tmp_path.iterdir())
