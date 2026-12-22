# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Files API v2 recovery
# MAGIC Leave disabled and set widget behavior to **Do Nothing**.
# MAGIC Only an approved one-time request may supply the private plan and counters.
# MAGIC Injection and recovery can leave synthetic files in the internal volume.

# COMMAND ----------

import json
import sys

widgets = dbutils.widgets  # noqa: F821 - provided by Databricks
widgets.dropdown("mode", "disabled", ["disabled", "guarded_recovery_v2"])
for key in (
    "catalog",
    "expected_version",
    "execution_count",
    "repair_count",
    "spec",
    "checksum",
):
    widgets.text(key, "")

# COMMAND ----------


def diagnose() -> dict:
    try:
        mode = widgets.get("mode")
        if mode == "disabled":
            return {"status": "disabled"}
        if widgets.get("execution_count") != "1" or widgets.get("repair_count") != "0":
            return {"status": "inconclusive", "error_category": "attempt"}
        from lakehouse_lab import __version__

        if (
            mode != "guarded_recovery_v2"
            or sys.version_info[:2] != (3, 12)
            or widgets.get("catalog") != "lakehouse_lab_dev"
            or widgets.get("expected_version") != __version__
        ):
            raise ValueError("Invalid settings")
        from lakehouse_lab.diagnostics.files_api_managed_recovery import run_recovery

        return run_recovery(widgets.get("spec"), widgets.get("checksum"))
    except Exception:
        return {"status": "inconclusive", "error_category": "setup"}


# COMMAND ----------

result = diagnose()
print(json.dumps(result, sort_keys=True))
if result["status"] not in ("passed", "disabled"):
    raise RuntimeError(
        "Recovery diagnostic stopped. Review the sanitized observations."
    )
