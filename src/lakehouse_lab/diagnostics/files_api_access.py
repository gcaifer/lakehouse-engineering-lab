"""One authenticated metadata request to the workspace's regional Files API."""

import re
import ssl
from collections.abc import Callable
from contextlib import closing
from http.client import HTTPSConnection
from time import perf_counter

_DIRECTORY = (
    "/api/3.0/fs/directories/Volumes/lakehouse_lab_dev/metadata/generator_internal/"
)


def check_directory(
    *, workspace_id: int, region: str, authorize: Callable[[], str]
) -> dict:
    """Check directory access without listing, reading or modifying any file."""
    if (
        type(workspace_id) is not int
        or not 0 < workspace_id < 2**63
        or not isinstance(region, str)
        or not re.fullmatch(r"[a-z]{2}-[a-z]+-[0-9]+", region)
    ):
        raise ValueError("Invalid AWS workspace metadata")

    host = f"{workspace_id}.storage.{region}.cloud.databricks.com"
    start = perf_counter()
    stage = "tls"
    try:
        with closing(
            HTTPSConnection(host, timeout=10, context=ssl.create_default_context())
        ) as connection:
            connection.connect()
            stage = "oauth"
            authorization = authorize()
            if not re.fullmatch(r"Bearer [A-Za-z0-9._~+/-]+=*", authorization):
                raise ValueError("Invalid OAuth header")
            stage = "head"
            connection.request(
                "HEAD", _DIRECTORY, headers={"Authorization": authorization}
            )
            with connection.getresponse() as response:
                code = response.status
                if type(code) is not int or not 100 <= code <= 599:
                    raise ValueError("Invalid HTTP status")
                # http.client never follows redirects. Reject a Location even on 200.
                success = code == 200 and response.getheader("Location") is None
    except Exception:
        # TLS, SDK and transport exceptions can include private workspace details.
        return {"status": "failed", "stage": stage}
    return {
        "status": "passed" if success else "failed",
        "stage": stage,
        "http_status": code,
        "duration_ms": round((perf_counter() - start) * 1000),
    }
