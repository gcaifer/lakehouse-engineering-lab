# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Files API conditional upload
# MAGIC Keep disabled during setup. Set widget behavior to **Do Nothing**.
# MAGIC Only use the reviewed one-time job request after execution approval.
# MAGIC Leave the execution counters empty during setup. Never type them manually.
# MAGIC This can leave one synthetic CSV in the internal development volume.
# MAGIC Never supply a token, workspace URL or storage path.

# COMMAND ----------

import json
import sys

widgets = dbutils.widgets  # noqa: F821 - provided by Databricks
widgets.dropdown(
    "mode", "disabled", ["disabled", "guarded_upload", "guarded_upload_v2"]
)
widgets.text("catalog", "")
widgets.text("expected_version", "")
widgets.text("execution_count", "")
widgets.text("repair_count", "")

# COMMAND ----------


def diagnose() -> dict:
    try:
        mode = widgets.get("mode")
        if mode == "disabled":
            return {"status": "disabled"}
        if (
            mode not in ("guarded_upload", "guarded_upload_v2")
            or sys.version_info[:2] != (3, 12)
            or widgets.get("catalog") != "lakehouse_lab_dev"
        ):
            raise ValueError("Invalid diagnostic settings")
        # Jobs resolves string parameters. Reject missing or literal references too.
        if widgets.get("execution_count") != "1" or widgets.get("repair_count") != "0":
            return {"status": "failed", "stage": "attempt"}

        from lakehouse_lab import __version__

        if widgets.get("expected_version") != __version__:
            raise ValueError("Unexpected diagnostic wheel")

        from lakehouse_lab.diagnostics.files_api_runtime import run_in_workspace
        from lakehouse_lab.diagnostics.files_api_upload import (
            check_upload,
            check_upload_v2,
        )

        if mode == "guarded_upload_v2":
            return run_in_workspace(
                check_upload_v2, require_volume_owner=True, use_workspace_host=True
            )
        return run_in_workspace(check_upload, require_volume_owner=True)
    except Exception:
        return {"status": "failed", "stage": "setup"}


# COMMAND ----------

# MAGIC %md
# MAGIC Expect v2 PUTs to return 204, then two 409 already-exists errors.
# MAGIC For v3 expect 200, 412 and 412. A fresh GET after
# MAGIC each must match the original bytes. Do not rerun after an ambiguous
# MAGIC result. Keep automatic retries off and return the mode to disabled.

# COMMAND ----------

result = diagnose()
print(json.dumps(result, sort_keys=True))
if result["status"] == "failed":
    raise RuntimeError("Files API upload check stopped. Review the reported stage.")
