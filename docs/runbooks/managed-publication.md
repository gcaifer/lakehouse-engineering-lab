# Exclusive publication diagnostic

Step 1.5.2.2a runs locally with synthetic data. Keep all fixtures in a fresh temporary directory. The diagnostic refuses Unity Catalog volume paths, DBFS paths, redirected roots and reused experiment IDs.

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

The default 60-second budget is checked between probes. Skipped, denied or unsupported operations supply no positive evidence. Keep raw reports and local paths outside Git. The managed volume notebook, uploads and runs belong to later approvals.
