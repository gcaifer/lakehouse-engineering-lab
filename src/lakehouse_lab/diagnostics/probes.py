"""Bounded, independent probes. Only fixed labels and error categories leave a run."""

import errno
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from time import perf_counter
from typing import Literal

from lakehouse_lab.delivery import DeliveryError

type Status = Literal[
    "PASS", "FAIL", "UNSUPPORTED", "DENIED", "SKIPPED", "ERROR", "INCONCLUSIVE"
]


@dataclass(frozen=True, slots=True)
class Result:
    test_id: str
    operation: str
    status: Status
    duration_ms: int
    error_type: str | None = None
    errno: int | None = None
    reason: str | None = None


def _classify(exc: Exception) -> Status:
    if isinstance(exc, NotImplementedError):
        return "UNSUPPORTED"
    if isinstance(exc, PermissionError):
        return "DENIED"
    if isinstance(exc, OSError):
        if exc.errno in (errno.ENOSYS, errno.ENOTSUP, errno.EOPNOTSUPP):
            return "UNSUPPORTED"
        if exc.errno in (errno.EINVAL, errno.EXDEV):
            return "INCONCLUSIVE"
        if exc.errno == errno.EROFS:
            return "DENIED"
    if isinstance(
        exc, (DeliveryError, FileNotFoundError, FileExistsError, UnicodeError)
    ):
        return "FAIL"
    return "ERROR"


@dataclass
class Suite:
    deadline: float
    results: dict[str, Result] = field(default_factory=dict)

    def passed(self, key: str) -> bool:
        return self.results[key].status == "PASS"

    def check(
        self, key: str, label: str, probe: Callable[[], bool], *requires: str
    ) -> bool:
        if key in self.results:
            raise ValueError("Duplicate diagnostic ID")
        start = perf_counter()
        reason = next((item for item in requires if not self.passed(item)), None)
        if start >= self.deadline:
            reason = "budget"
        status: Status = "SKIPPED"
        error = number = None
        if reason is None:
            try:
                status = "PASS" if probe() else "FAIL"
            except Exception as exc:
                status = _classify(exc)
                error = (
                    type(exc).__name__
                    if type(exc).__module__ == "builtins"
                    else "ProbeError"
                )
                if isinstance(exc, OSError) and type(exc.errno) is int:
                    number = exc.errno
        self.results[key] = Result(
            key,
            label,
            status,
            round((perf_counter() - start) * 1000),
            error,
            number,
            reason,
        )
        return self.passed(key)


def require_existing(action: Callable[[], object]) -> bool:
    """Only an explicit EEXIST is evidence that a duplicate was refused."""
    try:
        action()
    except FileExistsError:
        return True
    return False


def sync_directory(path: os.PathLike[str]) -> bool:
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return True
