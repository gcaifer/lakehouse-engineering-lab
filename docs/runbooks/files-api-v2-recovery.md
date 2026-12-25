# Files API v2 recovery diagnostic

Experiment 0006 asks whether a later writer can finish a batch at the original immutable paths. Notebook 06 starts disabled. Keep widget behavior set to **Do Nothing** and leave run counters to Jobs. [Experiment](../experiments/0006-managed-files-api-v2-recovery.md) · [Notebook source](../../notebooks/diagnostics/06_files_api_v2_recovery.py)

## Reproduce the offline checks

Use the reviewed revision with Python 3.12 and the locked environment. Run these commands from the repository root.

```bash
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pytest -q tests/unit/diagnostics/test_files_api_{submission,recovery_plan,v2_recovery}.py tests/integration/test_files_api_{managed_recovery,access_notebook,v2_recovery}.py
uv run --locked pytest
uv build --wheel --out-dir dist/files-api-v2-recovery-not-found
sha256sum dist/files-api-v2-recovery-not-found/*.whl notebooks/diagnostics/06_files_api_v2_recovery.py
```

Compare both hashes with the corrected artifact record. Several diagnostics use the same package version. Stop on a mismatch. [Phase D.3 evidence](../milestones/01-synthetic-data-generation.md#phase-d3--first-injection-inconclusive)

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
wheel, = Path("dist/files-api-v2-recovery-not-found").glob("*.whl")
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

## D.2 — Verified workspace artifacts

The read-only preflight verified the active identity, metastore, catalog binding and managed volume ownership. The two artifacts from `f29618b` were uploaded with overwrite disabled, then exported for byte and digest comparison. That revision-specific folder holds the artifacts used for the first injection. [Phase D.2 evidence](../milestones/01-synthetic-data-generation.md#phase-d2--workspace-artifacts-verified)

The first injection stopped when the observer received an unclassified 404. The replacement pilot used a fresh plan and the corrected artifacts from `d952194`. Both corrected exports matched the reviewed hashes. The initial root, token and artifacts belong to the inconclusive attempt. [First injection](../milestones/01-synthetic-data-generation.md#phase-d3--first-injection-inconclusive)

## D.3 preflight

The read-only checks verified workspace access and found zero visible active runs. Databricks documents the fair-use shutdown and concurrent task limit. The published limits do not specify a meter for remaining compute quota. [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

1. Use the existing personal Free Edition workspace, its serverless environment, its workspace Files API v2 endpoint and its managed volume. The owner confirmed the edition, and Phase B.6 exercised Files API v2 in that workspace. The no-cost Free Edition terms are the cost basis for this scope. Stop if Databricks indicates a charge, upgrade, trial or external cloud resource is required. [Free Edition terms](https://www.databricks.com/legal/databricks-free-edition)
2. Record the network route as unverified. The general Files API pricing guide distinguishes same-region egress from public-internet and cross-region egress. Workspace and volume metadata alone cannot establish the route. If a Files API charge applies to this Free Edition use, hold the pilot for review. [Databricks networking costs](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management)
3. Reconfirm the active identity, catalog binding, volume access and the two exported hashes before submission. For the separately approved `pilot` / `inject` run, use the pinned plan and one submission token. Require one serverless task with 300-second run and task timeouts and retries disabled. Let Databricks determine compute availability when it admits the run. A quota rejection leaves the pilot inconclusive. Stop and reconcile the original request before considering further action.

Before each approved run, call `build_recovery_submission(artifact_directory=folder, plan=plan, expected_sha256=pin, group=group, role=role)` with the verified `/Users/...` folder, original plan bytes and separately retained digest. The builder returns a private request in memory. Keep requests, widget values, run IDs and raw exports out of logs and Git.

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

For a missing file, require HTTP 404 with `NOT_FOUND` or `RESOURCE_DOES_NOT_EXIST`, verified bytes from a known-good file and a successful parent-directory check. A 404 with any other code or a missing corroborating check leaves the sample inconclusive. [Databricks API error codes](https://docs.databricks.com/api/workspace/errors)

Require one successful task on attempt 0, no repairs, the expected role and cases, printed status `passed`, and null error categories. Check the notebook output separately from its source. The diagnostic budget is 240 seconds per role with 300-second task and run limits. The successful matrix allows 45 directory PUTs and 48 file PUTs including the three interrupted requests.

Stop on `failed`, `inconclusive`, missing evidence or unexpected counters. Review any uncertain submission against the original token. Never substitute a fresh plan or rerun blindly. Preserve all diagnostic objects until cleanup is approved. These samples cannot establish atomic visibility between reads or safety with concurrent writers.

## D.3 pilot result

The corrected pilot passed all three roles. The interrupted CSV and marker were absent during the upload pause and after disconnect. Recovery created the missing CSV and marker at the original paths. Independent verification read nine files and accepted the batch with zero writes. [Managed evidence](../milestones/01-synthetic-data-generation.md#phase-d3--csv-pilot-passed)

## D.4 follow-up result

The follow-up used the corrected pilot's pinned plan and verified artifact folder. Both interrupted manifests were absent at the paused and closed checkpoints. Recovery reused the exact files from both withheld acknowledgement cases and created only the three missing manifests. Independent verification accepted all four batches after 36 GETs and zero writes. [Follow-up evidence](../milestones/01-synthetic-data-generation.md#phase-d4--follow-up-cases-passed)

Phase D used all seven approved submissions. Review the completed evidence in Step 1.5.2.4 before selecting the managed publisher. Preserve the diagnostic objects and private receipts for review.
