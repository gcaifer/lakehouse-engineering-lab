# Exclusive publication diagnostic

The default local mode uses synthetic data in a fresh temporary directory. It refuses Unity Catalog volume paths, DBFS paths, redirected roots and reused experiment IDs. The [notebook](../../notebooks/diagnostics/02_managed_publication.py) explicitly selects managed storage only for the internal diagnostic volume.

## Reproduce the local baseline

Run from the repository root with Python 3.12 and the locked environment.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics/test_managed_publication.py tests/integration/test_managed_publication.py
uv run --locked python - <<'PYTHON'
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from lakehouse_lab.diagnostics.managed_publication import run_publication_experiment

with TemporaryDirectory() as directory:
    report = run_publication_experiment(Path(directory))
    print(Counter(row["status"] for row in report["results"]))
    for case, observation in report["observations"].items():
        print(case, observation)
PYTHON
```

The example removes its temporary directory at exit. The integration test passes the experiment UUID and report SHA-256 to a separate read-only process while its fixture still exists. It compares the stored bytes before and after verification. No credential, notebook or job is needed.

## Interpret the result

The local baseline produced 11 passes and 7 failures in the report. Check the individual [probe results](../experiments/0002-managed-publication.md) before drawing conclusions. A blocked retry preserves conflicting bytes but cannot finish the delivery. A reader accepting a prefix means the control path could signal completion before the writer finishes. Do not delete or repair individual files to force a pass.

The default 60-second budget is checked between probes. Skipped, denied or unsupported operations supply no positive evidence. Keep raw reports and local paths outside Git.

## Prepare the notebook and wheel locally

From the repository root, run the offline notebook tests and build the wheel in its own ignored directory.

```bash
uv run --locked pytest -q tests/integration/test_publication_notebook.py
uv build --wheel --out-dir dist/managed-publication
sha256sum dist/managed-publication/*.whl notebooks/diagnostics/02_managed_publication.py
```

The tests simulate widgets and route managed I/O to temporary local storage. They do not validate Databricks behavior. Keep both SHA-256 values with the reviewed revision. Older wheels share version 0.1.0. Check the uploaded bytes against the exact reviewed artifacts before execution.

## Prepare a later upload

Upload, probe execution, verification execution and cleanup each require separate approval. Use a fresh workspace artifact location to preserve earlier builds. Configure the reviewed wheel as a dependency of a Python 3.12 serverless CPU environment. Keep the notebook disabled during setup. Use no saved job, schedule, Spark action or SQL warehouse for this experiment.

The [recorded runs](../experiments/0002-managed-publication.md#databricks-free-edition-observations) used separate one-time notebook submissions in serverless environment 6. Each supplied the widget values as notebook parameters, used a distinct idempotency token and had a 600-second timeout. The interactive instructions below use the same parameters. Choose one execution method per approved run.

Before execution, review [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). Set [widget behavior](https://docs.databricks.com/aws/en/notebooks/widgets) to **Do Nothing** so edits cannot rerun cells. Use one manual execution at a time. Stop if quota or environment requirements cannot be met.

## Execution A — Probe

After approval, run the setup and function definition cells. Configure the widgets below. Select the mode last, then run only the final cell once.

| Widget | Probe | Verify |
| --- | --- | --- |
| `catalog` | `lakehouse_lab_dev` | Same catalog |
| `expected_version` | `0.1.0` | Same reviewed wheel |
| `experiment_id` | Empty | Canonical lowercase UUID from `volume.experiment_id` |
| `report_sha256` | Empty | Original lowercase digest from `volume.report_sha256` |
| `mode` | `probe` | `verify` |

The driver runs first in a temporary directory. The volume run uses a different UUID under `metadata/generator_internal/diagnostics/managed_publication/<uuid>/` in the development catalog. Every probe invocation creates a new experiment. The 30-second driver and 180-second volume budgets limit starting new probes. An active filesystem call, setup or report finalization can extend elapsed time.

Save the volume UUID and report digest privately outside the experiment tree. Retain both reports and compare results by probe ID and observation phase. A successful notebook execution can include failed safety checks. Preserve partial artifacts on any error. Reset the mode to disabled.

## Execution B — Verify

After separate approval, use a fresh Python execution with the same reviewed wheel. Run setup and definitions, supply the verify inputs above and run the final cell once. Use the saved volume digest, never one recalculated from the current file. Reset the mode to disabled afterwards.

PUB-12 checks the report digest, UUID, storage type and package version, then the exact complete manifest digest and all referenced parts. It reads only the original experiment. A failed check stops the notebook. This check cannot establish safe recovery of the interrupted cases. Review their original observations separately. No cleanup runs automatically on the volume.
