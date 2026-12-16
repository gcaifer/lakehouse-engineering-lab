# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Delta source state
# MAGIC Keep disabled during setup. Set widget behavior to **Do Nothing**.
# MAGIC Probe creates a dedicated table. Recover may complete a pending request.
# MAGIC Run each mode only after its own approval. No automatic cleanup.

# COMMAND ----------

import json
import sys
from uuid import UUID

widgets = dbutils.widgets  # noqa: F821 - provided by Databricks
widgets.dropdown("mode", "disabled", ["disabled", "probe", "recover"])
for name in ("catalog", "expected_version", "experiment_id", "checkpoint_sha256"):
    widgets.text(name, "")

# COMMAND ----------


def execute(statement: str, parameters: dict) -> list[dict]:
    """Force execution and collect at most two diagnostic rows per SELECT."""
    frame = spark.sql(statement, args=parameters)  # noqa: F821 - provided by Databricks
    return [row.asDict() for row in frame.collect()]


def diagnose() -> dict:
    mode = widgets.get("mode")
    if mode == "disabled":
        return {"status": "disabled"}
    if mode not in ("probe", "recover") or sys.version_info[:2] != (3, 12):
        raise ValueError("Check mode and Python version")

    from lakehouse_lab import __version__
    from lakehouse_lab.diagnostics.delta_experiment import run_delta_experiment

    if widgets.get("catalog") != "lakehouse_lab_dev":
        raise ValueError("Invalid diagnostic catalog")
    if widgets.get("expected_version") != __version__:
        raise ValueError("Unexpected diagnostic wheel")
    identity = widgets.get("experiment_id")
    key = UUID(identity)
    if key.version != 4 or str(key) != identity:
        raise ValueError("Expected a canonical experiment UUID")
    return run_delta_experiment(
        execute,
        mode=mode,
        experiment_id=key,
        checkpoint_sha256=widgets.get("checkpoint_sha256"),
    )


# COMMAND ----------

# MAGIC %md
# MAGIC Save the probe experiment_id and state_sha256 privately before recovery.
# MAGIC Use the same UUID and supply the saved state_sha256 as checkpoint_sha256.
# MAGIC Reset mode to disabled after each execution.

# COMMAND ----------

try:
    summary = diagnose()
except Exception:
    raise RuntimeError(
        "Delta diagnostic stopped. Check inputs and retained state."
    ) from None
print(json.dumps(summary, sort_keys=True))
