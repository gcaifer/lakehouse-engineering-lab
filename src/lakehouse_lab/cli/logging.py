"""Per-invocation stderr logging with an explicit field allowlist."""

import json
import logging
from datetime import UTC, datetime

_ALLOWED = {
    "source_system",
    "request_id",
    "batch_id",
    "mode",
    "status",
    "revision",
    "file_count",
    "record_count",
    "duration_ms",
    "exit_code",
    "hint",
}


class EventFormatter(logging.Formatter):
    def __init__(self, log_format: str):
        super().__init__()
        self.log_format = log_format

    def format(self, record: logging.LogRecord) -> str:
        stamp = (
            datetime.fromtimestamp(record.created, UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        fields = {key: value for key, value in record.fields.items() if key in _ALLOWED}
        if self.log_format == "json":
            return json.dumps(
                dict(
                    timestamp=stamp, level=record.levelname, event=record.msg, **fields
                ),
                sort_keys=True,
            )
        details = " ".join(f"{key}={value}" for key, value in fields.items())
        return f"{stamp} {record.levelname} {record.msg} {details}".rstrip()


def event_logger(level: str, log_format: str) -> logging.Logger:
    logger = logging.Logger("lakehouse_lab.cli", level)
    handler = logging.StreamHandler()
    handler.setFormatter(EventFormatter(log_format))
    logger.addHandler(handler)
    return logger
