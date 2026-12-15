import json
from datetime import UTC, datetime

import pytest

from lakehouse_lab import cli
from lakehouse_lab.cli.logging import event_logger
from lakehouse_lab.delivery import PublicationConflictError


def test_filtered_fields_utc_and_level(capsys):
    logger = event_logger("WARNING", "json")
    logger.info("hidden")
    logger.warning(
        "test",
        extra={
            "fields": {
                "access_token": "private",
                "manifest_path": "/private",
                "revision": 1,
            }
        },
    )
    event = json.loads(capsys.readouterr().err)
    assert datetime.fromisoformat(event.pop("timestamp")).tzinfo == UTC
    assert event == dict(event="test", level="WARNING", revision=1)


@pytest.mark.parametrize(
    "failure,code",
    [
        (RuntimeError, 1),
        (PermissionError, 6),
        (KeyboardInterrupt, 130),
        (PublicationConflictError, 4),
    ],
)
def test_no_exception_details(monkeypatch, capsys, failure, code):
    def fail(args):
        raise failure("/home/private/token")

    monkeypatch.setattr(cli, "run_command", fail)
    assert (
        cli.main(["source", "status", "--log-level", "DEBUG", "--log-format", "json"])
        == code
    )
    captured = capsys.readouterr()
    assert not captured.out and "private" not in captured.err
    assert json.loads(captured.err)["exit_code"] == code


def test_invalid_arguments_do_not_echo_input(capsys):
    assert cli.main(["generate", "--request-id", "sensitive", "--log-format=json"]) == 2
    captured = capsys.readouterr()
    assert not captured.out and "sensitive" not in captured.err
    assert json.loads(captured.err)["event"] == "configuration_rejected"
