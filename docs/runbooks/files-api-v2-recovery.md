# Files API v2 recovery diagnostic

[Experiment 0006](../experiments/0006-managed-files-api-v2-recovery.md) asks whether a later writer can finish a batch at the original immutable paths. **Phase D.1 covers offline validation only.** [Notebook 06](../../notebooks/diagnostics/06_files_api_v2_recovery.py) starts disabled. Keep widget behavior set to **Do Nothing**. Never type the counters manually.

## Reproduce the offline checks

Use the reviewed revision with Python 3.12 and the locked environment. Run these commands from the repository root.

```bash
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pytest -q tests/unit/diagnostics/test_files_api_{submission,recovery_plan,v2_recovery}.py tests/integration/test_files_api_{managed_recovery,access_notebook,v2_recovery}.py
uv run --locked pytest
uv build --wheel --out-dir dist/files-api-v2-recovery
sha256sum dist/files-api-v2-recovery/*.whl notebooks/diagnostics/06_files_api_v2_recovery.py
```

Compare both hashes with the [Phase D.1 record](../milestones/01-synthetic-data-generation.md#phase-d1--local-recovery-diagnostic). Several diagnostics use the same package version. Stop on a mismatch.

The [integration tests](../../tests/integration/test_files_api_managed_recovery.py) replace the TLS socket with a temporary volume. Python still serializes the requests and reads framed responses. The successful simulation discards incomplete requests. It exercises both groups and verifies five batches in fresh Python processes. Negative cases expose or retain prefixes, return ambiguous errors and change files between checkpoints. A passing test suite establishes the diagnostic's behavior under these simulations.

## Prepare one private plan

After the revision is reviewed, run this **once** in a clean checkout. Keep the plan in ignored local storage. Save its printed SHA-256 separately in private notes. The plan binds both artifacts, five batch IDs, generation inputs, inventories, cutoffs and six distinct submission tokens. Preserve those exact bytes across runs.

```bash
uv run --locked python - <<'PYTHON'
import os
import subprocess
from hashlib import sha256
from pathlib import Path

from lakehouse_lab.diagnostics.files_api_recovery_plan import prepare_recovery_plan

if subprocess.check_output(["git", "status", "--porcelain"]):
    raise SystemExit("Use the clean reviewed revision")
revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
wheel, = Path("dist/files-api-v2-recovery").glob("*.whl")
notebook = Path("notebooks/diagnostics/06_files_api_v2_recovery.py")
plan = prepare_recovery_plan(
    revision=revision,
    wheel_sha256=sha256(wheel.read_bytes()).hexdigest(),
    notebook_sha256=sha256(notebook.read_bytes()).hexdigest(),
)
folder = Path("tmp/files-api-v2-recovery")
folder.mkdir(mode=0o700, parents=True, exist_ok=True)
target = folder / (revision[:12] + ".json")
with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as out:
    out.write(plan)
print(sha256(plan).hexdigest())
PYTHON
```

The [builder](../../src/lakehouse_lab/diagnostics/files_api_recovery_plan.py) checks the retained digest and regenerates the plan offline. The notebook receives only the selected role, group, experiment ID, batch IDs and trusted manifest hashes in a compact specification with a checksum. The checksum detects accidental changes. Anyone able to replace both parameters can compute a new checksum. Limit execution to reviewed requests in the personal workspace.

## D.2 — Managed prerequisites

1. Obtain preflight approval. Confirm personal [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), available quota and zero additional cost for this [network route](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management). A successful earlier upload leaves the route unresolved. Stop on uncertainty.
2. Check workspace access, active identity, metastore, managed volume ownership and [required privileges](https://docs.databricks.com/aws/en/volumes/privileges). Keep the existing internal volume isolated from ingestion. Allow only one writer.
3. Separately approve uploading both reviewed artifacts to a fresh workspace folder under the user's home ending in `lakehouse-engineering-lab/diagnostics/files-api-v2-recovery-<first 12 revision digits>`. Disable overwrite. Verify the exported wheel and notebook source against the retained hashes. Preserve the folder unchanged for all six roles.
4. Before each approved run, call `build_recovery_submission(artifact_directory=folder, plan=plan, expected_sha256=pin, group=group, role=role)` with the verified `/Users/...` folder, original plan bytes and separately retained digest. The function returns a private request in memory. Keep requests, widget values, run IDs and raw exports out of logs and Git.

## D.3 and D.4 — Interpret each manual run

Submit one reviewed [one-time request](https://docs.databricks.com/api/jobs/v2/submit-run) per approval. Use group `pilot` first. Request approval for `follow_up` only after all three pilot roles pass. Roles run separately in the order below. The operator controls this sequence. The notebook cannot verify an earlier approval.

| Role | Required evidence |
| --- | --- |
| `inject` | Nine directory PUTs per case. Interrupted targets are absent during the pause and after close. Withheld acknowledgements leave exact files. Only the completed manifest yields an accepted reader verdict. |
| `recover` | The restart sample matches injection. Every preceding CSV is intact. The replay sample accepts the full batch without planning another write. |
| `verify` | An independent run reads one trusted marker and eight CSVs per case. Require nine GETs, zero PUTs and an accepted verdict. |

| Case in run order | Injection file PUTs | Recovery file PUTs |
| --- | ---: | ---: |
| `csv_half` | 8 | 2 |
| `manifest_half` | 9 | 1 |
| `manifest_lf` | 9 | 1 |
| `csv_ack` | 8 | 1 |
| `manifest_ack` | 9 | 0 |

The [transport](../../src/lakehouse_lab/diagnostics/files_api_recovery_http.py) stops on incomplete [directory listings](https://docs.databricks.com/api/files/v2/list-directory-contents). It uses a fresh connection for every operation. A partial PUT deliberately has no HTTP response. The observer uses a separate connection on the same driver with a five-second budget. The [reader](../../src/lakehouse_lab/diagnostics/files_api_managed_recovery.py) checks the raw marker against the offline digest before following paths. A lost acknowledgement is simulated by hiding a successful 204 from the writer.

Require one successful task on attempt 0, no repairs, the expected role and cases, printed status `passed`, and null error categories. Check the notebook output separately from its source. The diagnostic budget is 240 seconds per role with 300-second task and run limits. The successful matrix allows 45 directory PUTs and 48 file PUTs including the three interrupted requests.

Stop on `failed`, `inconclusive`, missing evidence or unexpected counters. Review any uncertain submission against the original token. Never substitute a fresh plan or rerun blindly. Preserve all diagnostic objects until cleanup is approved. These samples cannot establish atomic visibility between reads or safety with concurrent writers.
