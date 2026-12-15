# Filesystem compatibility runbook

Use this experiment to evaluate a storage boundary before placing persistent generator state or published deliveries there. The [experiment record](../experiments/0001-databricks-filesystem-compatibility.md) maps probe IDs to operations.

## Reproduce the local baseline

From the repository root, run the following commands. The temporary directory is removed after the Python process exits. The integration test separately verifies read-only recovery in a fresh process.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics tests/integration/test_filesystem_diagnostics.py
uv run --locked python - <<'PYTHON'
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from lakehouse_lab.diagnostics import run_experiment, verify_persistence

with TemporaryDirectory() as directory:
    root = Path(directory)
    report = run_experiment(root, storage="local", expected_version="0.1.0")
    checks = verify_persistence(
        root,
        storage="local",
        experiment_id=UUID(report["experiment_id"]),
        report_sha256=report["report_sha256"],
    )
    for rows in (report["results"], checks):
        print(Counter(row["status"] for row in rows))
PYTHON
```

Expect 40 initial passes and five persistence passes on the tested Ubuntu filesystem. Other filesystems can produce different results. Use a trusted, empty temporary root with a single writer. A UUID collision or redirected experiment path must stop the run.

## Prepare a later Databricks run

Step 1.5.1.3a is local only. Upload, initial execution, independent verification and cleanup each require separate approval. No notebook run, job, SQL warehouse, trigger or schedule is needed for the local checks.

1. After upload approval, build the wheel from the reviewed revision and retain the artifact SHA-256 privately. Use a unique artifact location for this build. Version 0.1.0 is shared with earlier builds and alone cannot identify the wheel.
2. Upload the wheel and [Databricks source notebook](../../notebooks/diagnostics/01_filesystem_compatibility.py) to the approved workspace location. Use a Python 3.12 serverless CPU environment with that wheel configured as a dependency. Keep the notebook disabled. Do not execute cells during upload.
3. Before initial execution, confirm the approved catalog and the existing internal volume. The notebook builds the path from a catalog name and the fixed suffix `metadata/generator_internal`. Supply only the approved catalog name. Never enter a storage URL, credential, personal identifier or landing path.
4. Use one manual execution at a time. Review [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and stop if resources are unavailable. The notebook uses Python filesystem operations with no Spark actions or SQL statements.

## Execution A — Probe after approval

Run the imports and widget setup cells. Configure the following inputs, then run the remaining cells once.

| Widget | Value |
| --- | --- |
| `mode` | `probe` |
| `catalog` | `lakehouse_lab_dev` |
| `expected_version` | `0.1.0` for the current wheel |
| `experiment_id` | Empty |
| `report_sha256` | Empty |

The driver baseline runs inside a temporary directory. A separate UUID identifies the managed experiment under `diagnostics/filesystem_compatibility/<uuid>/` in the internal volume. A second invocation of probe mode creates a new experiment. Reset the mode to disabled after the run.

Save **volume.experiment_id** and **volume.report_sha256** from the returned summary outside the experiment tree. The stored report does not include its own digest. Also retain the comparison and per-probe results privately. Do not derive the expected digest from the report during recovery. The driver and volume use different UUIDs.

The notebook checks budgets before starting each probe. Allow 30 seconds for the driver baseline and 180 seconds for the volume probes. These are cooperative limits. Initialization, active filesystem calls, temporary cleanup and report finalization may extend elapsed time. The probe count is fixed. Payloads are small synthetic fixtures with a 64 KiB ceiling per diagnostic file and a target below 5 MiB per experiment. No automatic retry loop is configured.

## Execution B — Verify after separate approval

Use a fresh Python execution context and the same approved wheel and catalog. Run widget setup, select `verify`, and supply the UUID and digest saved from the volume result. Run the remaining cells. The verifier reads the original tree without creating a new experiment. Its probe budget is 60 seconds. Record whether the compute session also changed. Never infer a different physical host merely from a Python restart.

If the directory, fixture or trusted digest check fails, the notebook displays the check results and raises an error. PS-04 and PS-05 depend on successful state and publication observations in execution A. Review every result even when the notebook completes successfully.

## Interpret and preserve results

| Status | Action |
| --- | --- |
| PASS | Record the observed behavior and environment |
| FAIL | Investigate missing data, conflicting content or a violated expectation |
| UNSUPPORTED | Record the unsupported primitive and evaluate an alternative |
| DENIED | Check access and storage restrictions before drawing conclusions |
| INCONCLUSIVE | Investigate ambiguous errors such as cross-device or invalid argument responses |
| SKIPPED | Inspect the prerequisite test ID or budget reason |
| ERROR | Investigate the sanitized error type and OS error number |

Setup failures, incompatible runtime checks and untrustworthy report writes stop execution. If a run fails, preserve its artifacts and investigate before authorizing another run. Keep raw paths, private identities, screenshots and storage URLs out of Git. Publish only reviewed, sanitized evidence. Any subsequent cleanup must be scoped to an explicitly approved experiment UUID. Never delete the volume root or unrelated experiments.
