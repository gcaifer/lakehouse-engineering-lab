"""Notebook authentication shared by the two Files API diagnostics."""

import re
from collections.abc import Callable

INTERNAL_VOLUME = "lakehouse_lab_dev.metadata.generator_internal"


def workspace_host(url: str) -> str:
    """Accept only an HTTPS AWS workspace origin from the runtime SDK."""
    match = re.fullmatch(
        r"https://([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.cloud\.databricks\.com)/?",
        url,
    )
    if not match:
        raise ValueError("Invalid AWS workspace origin")
    return match[1]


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


def run_in_workspace(
    check: Callable[..., dict],
    *,
    require_volume_owner: bool = False,
    use_workspace_host: bool = False,
) -> dict:
    """Call a fixed diagnostic with runtime metadata and deferred files OAuth."""
    stage = "runtime"
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.config import Config

        options = dict(
            http_timeout_seconds=10, retry_timeout_seconds=10, debug_headers=False
        )
        client = WorkspaceClient(config=Config(auth_type="runtime", **options))
        if client.config.auth_type != "runtime":
            raise ValueError("Expected AWS notebook authentication")
        workspace_host(client.config.host)

        stage = "metadata"
        assignment = client.metastores.current()
        summary = client.metastores.summary()
        if (
            not assignment.metastore_id
            or assignment.metastore_id != summary.metastore_id
            or summary.cloud.lower() != "aws"
        ):
            raise ValueError("Unexpected workspace metadata")

        if use_workspace_host and not require_volume_owner:
            raise ValueError("Workspace upload requires owner validation")
        if require_volume_owner:
            stage = "identity"
            user = client.current_user.me()
            volume = client.volumes.read(name=INTERNAL_VOLUME)
            if (
                not isinstance(user.user_name, str)
                or not user.user_name.strip()
                or user.active is not True
                or not isinstance(volume.owner, str)
                or not volume.owner.strip()
                or volume.full_name != INTERNAL_VOLUME
                or volume.metastore_id != assignment.metastore_id
                or volume.volume_type.value != "MANAGED"
            ):
                raise ValueError("Cannot confirm execution identity or target")
            if user.user_name != volume.owner:
                return {"status": "failed", "stage": stage, "owner_match": False}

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

        stage = "metadata"
        if use_workspace_host:
            regional_host(assignment.workspace_id, summary.region)
            result = check(workspace_url=client.config.host, authorize=authorize)
        else:
            result = check(
                workspace_id=assignment.workspace_id,
                region=summary.region,
                authorize=authorize,
            )
        if require_volume_owner:
            result["owner_match"] = True
        return result
    except Exception:
        return {"status": "failed", "stage": stage}
