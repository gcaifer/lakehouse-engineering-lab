"""One-shot HTTPS operations for the bounded workspace v2 recovery experiment."""

import json
import re
import ssl
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from http.client import HTTPResponse, HTTPSConnection
from pathlib import PurePosixPath
from threading import Timer
from time import monotonic
from uuid import UUID

from .files_api_recovery_plan import GROUPS, ROLES, Case
from .files_api_runtime import INTERNAL_VOLUME, bearer_header, workspace_host
from .files_api_upload import _error_category

_VOLUME = "/Volumes/" + INTERNAL_VOLUME.replace(".", "/")
_FILES = "/api/2.0/fs/files"
_DIRS = "/api/2.0/fs/directories"


class Uncertain(Exception):
    """A fixed, public category for an observation that cannot establish safety."""


class Unsafe(Exception):
    """A fixed, public category for a demonstrated contract violation."""


class Withheld(Exception):
    """Only the transport knows the completed upload received 204."""


def _read(response: HTTPResponse, limit: int) -> bytes:
    length = response.getheader("Content-Length")
    if length is not None and (not length.isdecimal() or int(length) > limit):
        raise Uncertain("response_size")
    data = response.read(limit + 1)
    if len(data) > limit or (length is not None and len(data) != int(length)):
        raise Uncertain("response_size")
    return data


class Files:
    """Use one TLS connection per operation. Never redirect, retry or delete."""

    def __init__(
        self,
        workspace_url: str,
        authorize: Callable[[], str],
        deadline: float,
        experiment: UUID,
        case: Case,
        role: str,
    ) -> None:
        if (
            role not in ROLES
            or experiment.version != 4
            or case.batch.version != 4
            or not any(case.name in names for names in GROUPS.values())
        ):
            raise ValueError("Invalid recovery scope")
        self.host = workspace_host(workspace_url)
        self.case = case
        self.root = (
            f"{_VOLUME}/diagnostics/files_api_v2_recovery/{experiment}/{case.name}"
        )
        self.context = ssl.create_default_context()
        self.authorize = authorize
        self.authorization = None
        self.deadline = deadline
        self.role = role
        self.counts = dict(directory_put=0, file_put=0, get=0, head=0)
        self.statuses: list[int] = []
        self._pending: set[str] = set()
        self._armed = False

    def _absolute(self, path: str) -> str:
        if path != self.case.marker and not re.fullmatch(
            rf"published/{self.case.batch}/[a-z]+/[a-zA-Z0-9_-]+[.]csv", path
        ):
            raise Uncertain("path")
        return f"{self.root}/{path}"

    def remaining(self) -> float:
        seconds = self.deadline - monotonic()
        if seconds <= 0:
            raise Uncertain("budget")
        return min(10, seconds)

    @contextmanager
    def _request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
        *,
        total: int | None = None,
    ) -> Iterator[HTTPSConnection]:
        if method == "PUT":
            directory = path.startswith(_DIRS)
            if self.role == "verify" or (directory and self.role != "inject"):
                raise Uncertain("read_only")
            counter = "directory_put" if directory else "file_put"
            if self.counts[counter] >= 9:
                raise Uncertain("put_limit")
        else:
            counter = method.lower()
        with closing(
            HTTPSConnection(self.host, timeout=self.remaining(), context=self.context)
        ) as conn:
            conn.connect()
            if self.authorization is None:
                self.remaining()
                self.authorization = bearer_header(self.authorize)
            headers = {"Authorization": self.authorization}
            if body is None:
                headers["Cache-Control"] = "no-cache"
            else:
                headers["Content-Length"] = str(len(body) if total is None else total)
                headers["Content-Type"] = "application/octet-stream"
            self.remaining()
            self.counts[counter] += 1
            conn.request(method, path, body, headers)
            yield conn
            self.remaining()

    def _status(self, response: HTTPResponse) -> int:
        self.remaining()
        code = response.status
        if type(code) is not int or not 100 <= code <= 599:
            raise Uncertain("invalid_status")
        self.statuses.append(code)
        if response.getheader("Location") is not None or 300 <= code < 400:
            raise Uncertain("redirect")
        return code

    def _directory(self, method: str, path: str) -> bytes:
        with (
            self._request(method, _DIRS + path) as conn,
            conn.getresponse() as response,
        ):
            if self._status(response) != (204 if method == "PUT" else 200):
                raise Uncertain("directory")
            return _read(response, 65536) if method == "GET" else b""

    def prepare(self, files: dict[str, bytes]) -> None:
        """Walk down from the volume until the first confirmed missing component."""
        if self.role != "inject" or self.counts["directory_put"]:
            raise Uncertain("scope")
        parent = _VOLUME
        for name in self.root.removeprefix(_VOLUME + "/").split("/"):
            listing = json.loads(self._directory("GET", parent))
            entries = listing.get("contents")
            if listing.get("next_page_token", "") != "" or not isinstance(
                entries, list
            ):
                raise Uncertain("listing")
            children = {}
            for entry in entries:
                child = entry["name"]
                if (
                    not isinstance(child, str)
                    or child in ("", ".", "..")
                    or "/" in child
                    or child in children
                    or entry["path"].rstrip("/") != f"{parent}/{child}"
                ):
                    raise Uncertain("listing")
                children[child] = entry.get("is_directory")
            if name not in children:
                break
            if children[name] is not True:
                raise Uncertain("occupied_root")
            parent += "/" + name
        else:
            raise Uncertain("occupied_root")
        parents = [str(PurePosixPath(self._absolute(p)).parent) for p in files]
        if len(set(parents)) != 9 or len(parents) != 9:
            raise Uncertain("directory_plan")
        for directory in parents:
            self._directory("PUT", directory)

    def arm(self, paths: list[str]) -> None:
        """Restrict each writer to its planned missing files, once each."""
        limit = {"verify": 0, "inject": 9, "recover": 2}[self.role]
        if self._armed or len(paths) > limit or len(paths) != len(set(paths)):
            raise Uncertain("write_plan")
        self._pending = set(paths)
        self._armed = True

    def get(self, path: str, *, control_verified: bool = False) -> bytes | None:
        absolute = self._absolute(path)
        with (
            self._request("GET", _FILES + absolute) as conn,
            conn.getresponse() as response,
        ):
            code = self._status(response)
            if code == 200:
                return _read(response, 4096)
            category = _error_category(response)
            if code != 404 or category != "not_found" or not control_verified:
                raise Uncertain(category)
        self._directory("HEAD", str(PurePosixPath(absolute).parent))
        return None

    def put(
        self,
        path: str,
        data: bytes,
        *,
        cut: int | None = None,
        observe: Callable[[], None] | None = None,
        withhold: bool = False,
    ) -> None:
        if path not in self._pending:
            raise Uncertain("write_plan")
        self._pending.remove(path)
        if (cut is not None or withhold) and self.role != "inject":
            raise Uncertain("scope")
        if cut is not None and (not 0 < cut < len(data) or not observe or withhold):
            raise Uncertain("framing")
        url = f"{_FILES}{self._absolute(path)}?overwrite=false"
        with self._request("PUT", url, data[:cut], total=len(data)) as conn:
            if cut is not None:
                # Leave the request open only for the independent observation.
                original = self.deadline
                self.deadline = min(original, monotonic() + 5)
                # A slow observer must not hold the writer socket open indefinitely.
                guard = Timer(self.remaining(), conn.close)
                guard.start()
                try:
                    observe()
                    self.remaining()
                finally:
                    guard.cancel()
                    guard.join()
                    self.deadline = original
                return
            with conn.getresponse() as response:
                code = self._status(response)
                if code == 204:
                    if withhold:
                        raise Withheld
                    return
                category = _error_category(response)
                if code != 409 or category != "already_exists" or withhold:
                    raise Uncertain(category)
