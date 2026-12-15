"""CLI grammar. Parser errors never echo arbitrary argument values."""

import argparse
import re
from decimal import Decimal
from pathlib import Path
from uuid import UUID

from lakehouse_lab import __version__
from lakehouse_lab.generation import AnomalyConfig, GenerationConfig
from lakehouse_lab.generation.anomaly_config import OBSERVATION_SCENARIOS
from lakehouse_lab.generation.history import ConfigurationError
from lakehouse_lab.generation.state import ReservationConfig, validate_source

_SCENARIOS = (*OBSERVATION_SCENARIOS, "invalid_category")
_DEFAULTS = GenerationConfig()


class Parser(argparse.ArgumentParser):
    def __init__(self, **kwargs):
        super().__init__(allow_abbrev=False, **kwargs)

    def error(self, message: str) -> None:
        # argparse diagnostics can contain paths, secrets or an entire command line.
        match = re.match(r"argument (--[a-z-]+):", message)
        if match and match[1] in self._option_string_actions:
            raise ConfigurationError(f"Check {match[1]}. See {self.prog} --help.")
        if message.startswith("the following arguments are required"):
            raise ConfigurationError(
                f"Missing required arguments. See {self.prog} --help."
            )
        raise ConfigurationError(f"Invalid arguments. See {self.prog} --help.")


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise ValueError
    return value


def _anomaly(text: str) -> tuple[str, Decimal]:
    name, _, value = text.partition("=")
    if name not in _SCENARIOS or not re.fullmatch(
        r"(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)", value
    ):
        raise ValueError
    rate = Decimal(value)
    if rate > 1:
        raise ValueError
    return name, rate


def _source(parser: Parser) -> None:
    parser.add_argument("--source-system", default=_DEFAULTS.source_system)
    parser.add_argument("--state-root", type=Path, default=Path("data/source_state"))


def _dimensions(parser: Parser, *fields: str) -> None:
    parser.add_argument(
        "--seed",
        type=int,
        default=_DEFAULTS.seed,
        help="Repeat the initialization seed for initial generation",
    )
    for field in fields:
        parser.add_argument(
            "--" + field.replace("_", "-"),
            type=_positive,
            default=getattr(_DEFAULTS, field),
            help="Positive integer (default %(default)s)",
        )


def parse_arguments(argv: list[str]) -> argparse.Namespace:
    shared = Parser(add_help=False, argument_default=argparse.SUPPRESS)
    shared.add_argument("--log-level", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    shared.add_argument("--log-format", choices=("text", "json"))
    shared.add_argument("--output-format", choices=("text", "json"))
    parser = Parser(
        prog="lakehouse-lab",
        parents=[shared],
        description="Manage local synthetic field trial deliveries.",
    )
    parser.add_argument(
        "--version", action="version", version="%(prog)s " + __version__
    )
    commands = parser.add_subparsers(dest="command", required=True)
    source = commands.add_parser(
        "source", parents=[shared], help="Initialize or inspect a source"
    )
    actions = source.add_subparsers(dest="action", required=True)
    init = actions.add_parser("init", parents=[shared], help="Create a fresh source")
    _source(init)
    _dimensions(
        init, "crops", "seasons", "first_season_year", "locations", "genotypes_per_crop"
    )
    _source(
        actions.add_parser(
            "status", parents=[shared], help="Inspect progress without writing"
        )
    )
    generate = commands.add_parser(
        "generate", parents=[shared], help="Run or retry a delivery"
    )
    _source(generate)
    _dimensions(generate, "trials", "genotypes_per_trial", "replications")
    generate.add_argument("--mode", required=True, choices=("initial", "incremental"))
    generate.add_argument(
        "--request-id",
        type=UUID,
        required=True,
        help="Reuse the original UUID on retry",
    )
    generate.add_argument(
        "--rows-per-file",
        type=_positive,
        default=ReservationConfig(_DEFAULTS).rows_per_file,
    )
    generate.add_argument("--staging-root", type=Path, default=Path("data/staging"))
    generate.add_argument(
        "--anomaly",
        action="append",
        default=[],
        type=_anomaly,
        metavar="NAME=RATE",
        help="Repeat for distinct scenarios. Choices include " + ", ".join(_SCENARIOS),
    )
    generate.add_argument("--anomaly-seed", type=int, default=AnomalyConfig().seed)
    verify = commands.add_parser(
        "verify",
        parents=[shared],
        help="Verify a published control manifest and its CSV files",
    )
    verify.add_argument("--manifest", type=Path, required=True)
    for command in (generate, verify):
        command.add_argument("--output-root", type=Path, default=Path("data"))
    args = parser.parse_args(argv)
    if args.command != "verify":
        validate_source(args.source_system)
    if args.command == "generate":
        rates = dict(args.anomaly)
        if len(rates) != len(args.anomaly):
            raise ConfigurationError("Specify each anomaly only once")
        try:
            args.anomalies = AnomalyConfig(
                enabled=bool(rates), seed=args.anomaly_seed, **rates
            )
        except ValueError as exc:
            raise ConfigurationError("Check the combined anomaly rates") from exc
    return args
