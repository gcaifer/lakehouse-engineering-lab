# Experiment 0005 — Files API v2 interruption and recovery

**Phase C · Local simulation.** The writer recovered all three interrupted transfers when the receiver discarded incomplete bytes. Retaining a prefix blocked recovery at the original path in all six remaining cases. The independent reader withheld every incomplete delivery. These results describe the simulated receivers. The behavior of Databricks during an interruption remains unknown.

## Question

Can a single writer resume at the same paths after a disconnect while an independent reader accepts only complete batches?

[Phase B.6](../milestones/01-synthetic-data-generation.md#phase-b6--guarded-v2-execution) demonstrated that a completed v2 upload survived duplicate and conflicting creates on Databricks. The [v2 reference](https://docs.databricks.com/api/files/v2/upload-file) documents overwrite protection and a successful HTTP 204 response. It leaves open what readers can see during a transfer and what remains after a disconnect.

## Reproduce locally

Run from the repository root with Python 3.12. The locked environment supplies the package to both the writer and the isolated reader processes.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics/test_files_api{,_v2_recovery}.py tests/integration/test_files_api{,_v2_recovery}.py
uv run --locked python - <<'PYTHON'
from collections import Counter
from lakehouse_lab.diagnostics.files_api_v2_recovery import run_files_api_v2_recovery

report = run_files_api_v2_recovery()
print(Counter(row["status"] for row in report["results"]))
for row in report["results"]:
    case = row["operation"]
    print(case, row["status"], report["observations"][case])
PYTHON
```

Expect **11 PASS and 6 FAIL** across 17 probes. The six failures identify storage behavior that violates the proposed publication contract. The [integration tests](../../tests/integration/test_files_api_v2_recovery.py) require those exact failures, unchanged files and a rejected reader verdict. An error, timeout or skipped probe provides no evidence of safety.

## Method

The [v2 diagnostic](../../src/lakehouse_lab/diagnostics/files_api_v2_recovery.py) reuses the [v3 simulation's receiver policies](0004-files-api-publication.md) and the existing deterministic fixture. Each case uses a separate temporary delivery root, eight synthetic CSVs and one canonical manifest. The batch ID and generation inputs are fixed. The observer keeps the trusted manifest digest outside staging.

1. **Prepare.** Check the manifest digest, staged CSV hashes and any existing destinations before the first write. Use the original [contract paths](../contracts/csv-source-contract.md#delivery-and-completion). Verify all eight parts before writing the control manifest last.
2. **Transfer.** Build in-memory requests for a fictional host. Every PUT includes the full byte length and `?overwrite=false`. GETs omit the query. Only a 204 or a 409 classified as already existing can proceed to byte comparison. A missing response stops the initial writer.
3. **Observe.** Pause synchronously at a chosen byte count. Record the target's length, SHA-256 and byte state during the pause, after disconnect and after recovery. At each checkpoint a fresh Python process receives only the root, batch ID and trusted digest. It invokes the [existing verifier](../../src/lakehouse_lab/generation/local_storage.py) to validate the exact manifest bytes and referenced CSVs. The experiment ran 37 reader processes across the 17 cases.
4. **Recover.** Remove the first staging directory and regenerate from the fixed inputs. The new writer checks the original digest and reconciles every destination. It creates missing files only when the control manifest is absent. Conflicts and uncertain reads stop publication. Compare device, inode and bytes for every pre-existing file.
5. **Replay.** Remove regenerated staging before the final independent read. Repeat successful publication once from fresh staging and require zero additional PUTs and unchanged files.

The default probe budget is 60 seconds. Each child has at most five seconds or the remaining budget, whichever is smaller. The [unit tests](../../tests/unit/diagnostics/test_files_api_v2_recovery.py) cover malformed requests, readback mismatches, timeouts and ambiguous responses. The experiment uses temporary local files and no network, cloud credentials or managed compute.

## Interruption results

An [incomplete HTTP request](https://www.rfc-editor.org/rfc/rfc9112.html#section-6.3) declares the full length but delivers fewer bytes. The three cutoffs were 111 of 222 bytes for the last CSV, 1,268 of 2,536 for the manifest and 2,535 of 2,536 for the manifest missing only its final newline.

| Simulated policy | Target during pause | After disconnect | Recovery | Reader after recovery |
| --- | --- | --- | --- | --- |
| Discard incomplete bytes | Absent | Absent | 3 of 3 succeeded | Accepted all three |
| Retain on close | Absent | Prefix | 3 of 3 blocked | Rejected all three |
| Expose immediately | Prefix | Prefix | 3 of 3 blocked | Rejected all three |

The reader rejected all nine deliveries during the pause and after disconnect. Under discard, recovery issued two PUTs for the interrupted CSV case (the last part and the manifest) and one PUT for each interrupted manifest. Under retain and expose, recovery issued zero PUTs and preserved the conflicting bytes. A reader that refuses a partial delivery protects ingestion, but the writer still cannot finish at an occupied immutable path.

## Lost responses and negative controls

| Case | Observed result |
| --- | --- |
| Lost CSV acknowledgement | The final CSV was complete. Recovery wrote only the manifest. The reader then accepted the batch. |
| Lost manifest acknowledgement | The reader accepted the complete batch immediately. The writer verified it without another PUT. |
| Shortened staging manifest | The writer detected the mismatch before any PUT. |
| Complete request carrying a short manifest | Bypassing the writer sent all 2,535 declared bytes and returned 204. The digest check rejected the stored manifest. |
| Same-length corruption | The writer found the conflict during reconciliation and preserved the existing bytes. |
| Unclassified 409 | The writer stopped after one PUT attempt. No manifest appeared. |
| Denied read or simulated read timeout | Each control stopped before any PUT. The independent reader rejected both deliveries. |

The last-byte case matters because JSON remains valid after the final newline disappears. A separate regression test showed that ordinary inventory verification accepted that document. Comparing it with the independently retained SHA-256 detected the change. All five successful recoveries or reconciliations replayed with zero writes.

## Decision boundary

Keep [ADR 0007](../decisions/0007-portable-generation-storage.md) proposed. This model discards writer state and staging within one parent process. It runs readers in separate processes on the same local filesystem. It cannot establish managed atomicity, cross-driver visibility or durability after a real driver loss.

Phase D requires a separate proposal for isolated managed paths, bounded interruption tests, an independent reader and recovery in a later execution. Recheck [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and [networking costs](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management) before requesting upload and execution approvals. If the managed receiver exposes or retains prefixes, revisit the Delta readiness registry before changing delivery paths or discovery.
