"""Notebook authentication shared by the two Files API diagnostics."""

import re
from collections.abc import Callable


def regional_host(workspace_id: int, region: str) -> str:
    """Derive the storage endpoint exclusively from AWS workspace metadata."""
    if (
        type(workspace_id) is not int
        or not 0 < workspace_id < 2**63
        or not isinstance(region, str)
        or not re.fullmatch(r"[a-z]{2}-[a-z]+-[0-9]+", region)
    ):
        raise ValueError("Invalid AWS workspace metadata")

    return f"{workspace_id}.storage.{region}.cloud.databricks.com"


def bearer_header(authorize: Callable[[], str]) -> str:
    """Reject malformed credentials before constructing HTTP headers."""
    value = authorize()
    if not isinstance(value, str) or not re.fullmatch(
        r"Bearer [A-Za-z0-9._~+/-]+=*", value
    ):
        raise ValueError("Invalid OAuth header")
    return value


def run_in_workspace(check: Callable[..., dict]) -> dict:
    """Call a fixed diagnostic with runtime metadata and deferred files OAuth."""
    stage = "runtime"
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.config import Config

        options = dict(
            http_timeout_seconds=10, retry_timeout_seconds=10, debug_headers=False
        )
        client = WorkspaceClient(config=Config(auth_type="runtime", **options))
        if client.config.auth_type != "runtime" or not re.fullmatch(
            r"https://[a-z0-9][a-z0-9-]{0,62}\.cloud\.databricks\.com/?",
            client.config.host,
        ):
            raise ValueError("Expected AWS notebook authentication")

        stage = "metadata"
        assignment = client.metastores.current()
        summary = client.metastores.summary()
        if (
            not assignment.metastore_id
            or assignment.metastore_id != summary.metastore_id
            or summary.cloud.lower() != "aws"
        ):
            raise ValueError("Unexpected workspace metadata")

        def authorize() -> str:
            scoped = Config(auth_type="runtime-oauth", scopes=["files"], **options)
            if (
                scoped.auth_type != "runtime-oauth"
                or scoped.get_scopes() != ["files"]
                or not scoped.host
                or scoped.host != client.config.host
            ):
                raise ValueError("Unexpected OAuth configuration")
            return scoped.authenticate()["Authorization"]

        return check(
            workspace_id=assignment.workspace_id,
            region=summary.region,
            authorize=authorize,
        )
    except Exception:
        return {"status": "failed", "stage": stage}
