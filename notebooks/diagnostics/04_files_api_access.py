# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Files API directory access
# MAGIC Keep disabled during setup. Set widget behavior to **Do Nothing**.
# MAGIC After approval, run once on the development workspace with the reviewed
# MAGIC wheel. Only the existing internal diagnostic directory is checked.
# MAGIC Never supply a token, workspace URL or storage path.

# COMMAND ----------

import json
import re
import sys

widgets = dbutils.widgets  # noqa: F821 - provided by Databricks
widgets.dropdown("mode", "disabled", ["disabled", "probe"])
widgets.text("catalog", "")
widgets.text("expected_version", "")

# COMMAND ----------


def diagnose() -> dict:
    stage = "setup"
    try:
        mode = widgets.get("mode")
        if mode == "disabled":
            return {"status": "disabled"}
        if (
            mode != "probe"
            or sys.version_info[:2] != (3, 12)
            or widgets.get("catalog") != "lakehouse_lab_dev"
        ):
            raise ValueError("Invalid diagnostic settings")

        from lakehouse_lab import __version__
        from lakehouse_lab.diagnostics.files_api_access import check_directory

        if widgets.get("expected_version") != __version__:
            raise ValueError("Unexpected diagnostic wheel")

        stage = "runtime"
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

        return check_directory(
            workspace_id=assignment.workspace_id,
            region=summary.region,
            authorize=authorize,
        )
    except Exception:
        return {"status": "failed", "stage": stage}


# COMMAND ----------

# MAGIC %md
# MAGIC Only HTTP 200 without a redirect passes. A pass confirms directory
# MAGIC metadata access. Upload behavior and network charges remain untested.
# MAGIC Reset the mode to disabled after an interactive check.

# COMMAND ----------

result = diagnose()
print(json.dumps(result, sort_keys=True))
if result["status"] == "failed":
    raise RuntimeError("Files API access check stopped. Review the reported stage.")
