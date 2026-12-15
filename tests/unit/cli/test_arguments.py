from decimal import Decimal
from uuid import UUID

import pytest

from lakehouse_lab.cli.arguments import parse_arguments
from lakehouse_lab.generation.anomaly_config import OBSERVATION_SCENARIOS
from lakehouse_lab.generation.history import ConfigurationError

BASE = ["generate", "--mode", "initial", "--request-id", str(UUID(int=1))]


def test_defaults_and_shared_options():
    args = parse_arguments(["--log-format", "json", *BASE, "--output-format", "text"])
    assert args.log_format == "json" and args.output_format == "text"
    assert args.request_id == UUID(int=1)
    assert (args.seed, args.trials, args.genotypes_per_trial, args.replications) == (
        42,
        10,
        50,
        3,
    )
    assert args.rows_per_file == 10000 and not args.anomalies.enabled


def test_all_anomaly_names_and_decimal_precision():
    options = []
    names = (*OBSERVATION_SCENARIOS, "invalid_category")
    for name in names:
        options.extend(["--anomaly", f"{name}=0.01234567890123456789"])
    args = parse_arguments([*BASE, *options, "--anomaly-seed", "12"])
    assert args.anomalies.enabled and args.anomalies.seed == 12
    assert all(
        getattr(args.anomalies, name) == Decimal("0.01234567890123456789")
        for name in names
    )


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["source"],
        ["verify"],
        ["generate"],
        BASE[:-2],
        BASE[:-1] + ["bad"],
        BASE + ["--trials", "-1"],
        BASE + ["--rows-per-file", "0"],
        BASE + ["--mode", "other"],
        BASE + ["--anomaly", "unknown=0.2"],
        BASE + ["--anomaly", "outlier=NaN"],
        BASE + ["--anomaly", "outlier=1.1"],
        BASE + ["--anomaly", "outlier=-.3"],
        BASE + ["--anomaly", "outlier"],
        BASE + ["--anomaly", "outlier=.1", "--anomaly", "outlier=.1"],
        BASE + ["--anomaly", "outlier=.8", "--anomaly", "missing_value=.3"],
        BASE + ["--source-system", "../unsafe"],
        BASE + ["--tri", "2"],
    ],
)
def test_bad_inputs(args):
    with pytest.raises(ConfigurationError):
        parse_arguments(args)
