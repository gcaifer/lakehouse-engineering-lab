# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Filesystem compatibility
# MAGIC Run manually after approval. Use a Python 3.12 CPU environment with the
# MAGIC approved wheel installed. Leave the mode disabled during setup.
# MAGIC Never point this notebook at landing data or live source state.

# COMMAND ----------

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

try:
    from lakehouse_lab.diagnostics import run_experiment, verify_persistence
except Exception:
    raise RuntimeError("Check the installed wheel and Python version") from None

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execution parameters
# MAGIC Set the catalog and expected wheel version before choosing a mode.
# MAGIC For a later read-only check, supply the original UUID and report digest.

# COMMAND ----------

widgets = dbutils.widgets  # noqa: F821 - supplied by the Databricks notebook runtime
widgets.dropdown("mode", "disabled", ["disabled", "probe", "verify"])
for name in ("catalog", "expected_version", "experiment_id", "report_sha256"):
    widgets.text(name, "")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Runtime and storage
# MAGIC The driver baseline uses a temporary directory. The persistent target is
# MAGIC restricted to the internal volume. Each probe run uses a fresh UUID.
# MAGIC The verification mode reads existing evidence without rerunning probes.

# COMMAND ----------


def diagnose() -> dict:
    mode = widgets.get("mode")
    catalog = widgets.get("catalog")
    version = widgets.get("expected_version")
    previous = widgets.get("experiment_id")
    digest = widgets.get("report_sha256")
    if mode == "disabled":
        return {"status": "disabled"}
    if not catalog or "/" in catalog or catalog in (".", ".."):
        raise ValueError("Invalid catalog")
    root = Path("/Volumes") / catalog / "metadata" / "generator_internal"
    if mode == "verify":
        checks = verify_persistence(
            root,
            storage="unity_catalog_volume",
            experiment_id=UUID(previous),
            report_sha256=digest,
        )
        return {"persistence": checks}
    if mode != "probe" or not version or previous or digest:
        raise ValueError("Check mode, version and evidence parameters")
    with TemporaryDirectory() as directory:
        local = run_experiment(
            Path(directory),
            storage="local",
            expected_version=version,
            budget_seconds=30,
        )
    managed = run_experiment(
        root,
        storage="unity_catalog_volume",
        expected_version=version,
        budget_seconds=180,
    )
    comparison = [
        {"test_id": a["test_id"], "driver": a["status"], "volume": b["status"]}
        for a, b in zip(local["results"], managed["results"], strict=True)
    ]
    return {"comparison": comparison, "driver": local, "volume": managed}


# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare results and retain evidence
# MAGIC FS and EX test files and exclusive creation. HL checks hard links.
# MAGIC ST checks file replacement and synchronization. PB tests a partial
# MAGIC publication, conflict detection, retry and independent verification.
# MAGIC Compare results by test ID. A skipped probe provides no positive evidence.
# MAGIC Save the **volume** UUID and report SHA-256 outside the experiment tree
# MAGIC for the separate PS checks. Never copy a storage path into a public log.

# COMMAND ----------

try:
    summary = diagnose()
except Exception:
    raise RuntimeError("Diagnostic setup or evidence handling failed") from None
print(json.dumps(summary, sort_keys=True, indent=2))
if "persistence" in summary and any(
    row["status"] != "PASS" for row in summary["persistence"][:3]
):
    raise RuntimeError("Persistent diagnostic evidence could not be verified")
