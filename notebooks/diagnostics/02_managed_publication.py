# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Exclusive publication
# MAGIC Leave disabled during setup. Configure widgets to **Do Nothing** on change.
# MAGIC Run the final cell manually only after approval. Use the reviewed wheel.
# MAGIC Probe creates synthetic diagnostics. Verify reads the original volume tree.

# COMMAND ----------

import json
import re
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

widgets = dbutils.widgets  # noqa: F821 - provided by Databricks
widgets.dropdown("mode", "disabled", ["disabled", "probe", "verify"])
for name in ("catalog", "expected_version", "experiment_id", "report_sha256"):
    widgets.text(name, "")

# COMMAND ----------


def diagnose() -> dict:
    mode = widgets.get("mode")
    if mode == "disabled":
        return {"status": "disabled"}
    if mode not in ("probe", "verify") or sys.version_info[:2] != (3, 12):
        raise ValueError("Check mode and Python version")

    from lakehouse_lab import __version__
    from lakehouse_lab.diagnostics.managed_publication import (
        run_publication_experiment,
        verify_publication_experiment,
    )

    catalog = widgets.get("catalog")
    if catalog != "lakehouse_lab_dev" or widgets.get("expected_version") != __version__:
        raise ValueError("Check the development catalog and wheel version")
    root = Path("/Volumes") / catalog / "metadata" / "generator_internal"
    previous = widgets.get("experiment_id")
    digest = widgets.get("report_sha256")
    if mode == "verify":
        key = UUID(previous)
        if str(key) != previous or not re.fullmatch("[a-f0-9]{64}", digest):
            raise ValueError("Check the retained evidence")
        result = verify_publication_experiment(
            root,
            storage="unity_catalog_volume",
            experiment_id=key,
            report_sha256=digest,
        )
        return {"verification": result}

    if previous or digest:
        raise ValueError("Probe requires empty evidence fields")
    with TemporaryDirectory() as directory:
        driver = run_publication_experiment(Path(directory), budget_seconds=30)
    volume = run_publication_experiment(
        root, storage="unity_catalog_volume", budget_seconds=180
    )
    return {"driver": driver, "volume": volume}


# COMMAND ----------

# MAGIC %md
# MAGIC Retain the **volume** experiment_id and report_sha256 privately.
# MAGIC Review individual safety checks even when the notebook succeeds.
# MAGIC Reset mode to disabled. Use a fresh execution for read-only verification.

# COMMAND ----------

try:
    summary = diagnose()
except Exception:
    raise RuntimeError("Check diagnostic inputs, wheel and storage") from None
print(json.dumps(summary, sort_keys=True))
if "verification" in summary and summary["verification"]["status"] != "PASS":
    raise RuntimeError("Independent delivery verification failed")
