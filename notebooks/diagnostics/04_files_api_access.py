# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Files API directory access
# MAGIC Keep disabled during setup. Set widget behavior to **Do Nothing**.
# MAGIC After approval, run once on the development workspace with the reviewed
# MAGIC wheel. Only the existing internal diagnostic directory is checked.
# MAGIC Never supply a token, workspace URL or storage path.

# COMMAND ----------

import json
import sys

widgets = dbutils.widgets  # noqa: F821 - provided by Databricks
widgets.dropdown("mode", "disabled", ["disabled", "probe"])
widgets.text("catalog", "")
widgets.text("expected_version", "")

# COMMAND ----------


def diagnose() -> dict:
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

        from lakehouse_lab.diagnostics.files_api_runtime import run_in_workspace

        return run_in_workspace(check_directory)
    except Exception:
        return {"status": "failed", "stage": "setup"}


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
