"""Installed command entry point."""

import sys
from itertools import pairwise
from logging import ERROR, WARNING
from time import perf_counter

from lakehouse_lab.delivery import DeliveryError, PublicationConflictError
from lakehouse_lab.generation.history import (
    ConfigurationError,
    RequestConflictError,
    StateError,
)

from .arguments import parse_arguments
from .commands import run_command
from .logging import event_logger
from .output import render

_EVENTS = {
    "initialized": "source_initialized",
    "ready": "source_status_read",
    "pending": "source_status_read",
    "published": "generation_completed",
    "resumed": "generation_resumed",
    "already_completed": "generation_already_completed",
    "verified": "verification_completed",
}


def _failure(exc: BaseException) -> tuple[int, str, str]:
    if isinstance(exc, ConfigurationError):
        return 2, "configuration_rejected", str(exc)
    if isinstance(exc, (RequestConflictError, PublicationConflictError)):
        return (
            4,
            "request_conflict",
            "Check the original request UUID and configuration",
        )
    if isinstance(exc, StateError):
        return (
            3,
            "source_state_error",
            "Check source status, initialization and state version",
        )
    if isinstance(exc, DeliveryError):
        return 5, "integrity_check_failed", "Inspect the manifest and published files"
    if isinstance(exc, OSError):
        return 6, "filesystem_error", "Check storage availability and permissions"
    if isinstance(exc, KeyboardInterrupt):
        return (
            130,
            "execution_interrupted",
            "Retry with the same request UUID and inputs",
        )
    return 1, "execution_failed", "Unexpected internal error"


def main(argv: list[str] | None = None) -> int:
    """Return a process exit code. Help and version use argparse's normal exit."""
    argv = sys.argv[1:] if argv is None else argv
    start = perf_counter()
    # Honor JSON diagnostics even when parsing fails before a namespace exists.
    as_json = "--log-format=json" in argv or any(
        x == "--log-format" and y == "json" for x, y in pairwise(argv)
    )
    logger = event_logger("INFO", "json" if as_json else "text")
    context = {}
    try:
        args = parse_arguments(argv)
        logger = event_logger(
            getattr(args, "log_level", "INFO"), getattr(args, "log_format", "text")
        )
        if args.command != "verify":
            context["source_system"] = args.source_system
        if args.command == "generate":
            context.update(request_id=str(args.request_id), mode=args.mode)
            logger.info("generation_started", extra={"fields": context})
        result = run_command(args)
        print(render(result, getattr(args, "output_format", "text")), flush=True)
        fields = {
            **context,
            **result,
            "duration_ms": round((perf_counter() - start) * 1000),
        }
        logger.info(_EVENTS[result["status"]], extra={"fields": fields})
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        code, event, hint = _failure(exc)
        level = WARNING if code in (2, 4) and logger.isEnabledFor(WARNING) else ERROR
        logger.log(
            level, event, extra={"fields": dict(**context, exit_code=code, hint=hint)}
        )
        return code
