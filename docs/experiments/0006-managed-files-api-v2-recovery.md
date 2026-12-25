# Experiment 0006 — Managed Files API v2 recovery

**Phase D · Managed experiment complete.** All five cases passed after the diagnostic learned to classify the workspace's missing-file response. The first injection remains inconclusive. [Managed results](#managed-results)

## Decision to inform

Can a single writer finish an interrupted [CSV delivery](../contracts/csv-source-contract.md#delivery-and-completion) at the original immutable paths in a later serverless run? Can an independent reader distinguish a complete batch from every incomplete state it observes?

[Phase B.6](../milestones/01-synthetic-data-generation.md#phase-b6--guarded-v2-execution) preserved one completed CSV through two conflicting creates. [Phase C](0005-files-api-v2-recovery.md) found that retaining even one partial file blocked recovery. A manifest missing just its final newline still parsed as valid JSON. Those simulations cannot tell us what the workspace endpoint retains.

Start with one interrupted CSV. A failure there would rule out direct publication before risking a partial completion marker. Keep v3 on hold after its unresolved HTTP 403. If v2 leaves an occupied path, evaluate immutable attempt directories with a Delta readiness registry separately. That alternative changes how consumers discover batches.

## Cases and expected recovery

Reuse the [Phase C fixture](../../src/lakehouse_lab/diagnostics/filesystem.py) with eight synthetic CSVs and one canonical UTF-8 manifest. Confirm lengths and cutoffs offline before approving the artifacts. Each case has its own batch and root.

| Group | Injection | Target after injection | Only new files allowed during recovery |
| --- | --- | --- | --- |
| Pilot | Send 111 of 222 bytes of the last CSV | Absent | Last CSV and manifest |
| Follow-up | Send 1,268 of 2,536 manifest bytes | Absent | Manifest |
| Follow-up | Send 2,535 manifest bytes, omitting the final LF | Absent | Manifest |
| Follow-up | Withhold acknowledgement of the last CSV | Exact CSV | Manifest |
| Follow-up | Withhold acknowledgement of the manifest | Exact manifest | None |

For an [incomplete request](https://www.rfc-editor.org/rfc/rfc9112.html#section-6.3), declare the full Content-Length, send the prefix and pause. Use a separate HTTPS connection on the same driver to inspect the target and marker within five seconds. Close the writer in a finally block without sending the remainder, even if observation fails. Sample again immediately after closure. A short upload with a matching shorter Content-Length would test a completed request.

For a lost acknowledgement, let the transport observe HTTP 204 and deliberately withhold that result from the writer. Stop the writer and inspect the destination independently. This simulates uncertainty at the application boundary. It does not reproduce packet loss.

## Three manual runs per group

1. **Inject.** List the nearest existing ancestor and confirm the case root is unused. Stop if the listing is inconclusive. Create only the [parent directories](https://docs.databricks.com/api/files/v2/create-directory) for the eight entities and control file. Directory creation is idempotent, so it cannot reserve a root. Verify each preceding CSV before continuing. Inject the selected fault and record the reader verdict at every checkpoint. Only the completed manifest with a withheld acknowledgement should yield an accepted batch during injection.
2. **Recover.** Before writing anything, repeat the observations in a new execution with fresh clients and staging and compare all nine destinations with the private plan. Require the exact pre-recovery state in the table, including every preceding file. Regenerate the fixture from fixed inputs and verify its digests. Create only the permitted missing files. Verify all eight CSVs before creating the manifest last. Discard staging, regenerate and replay the same reconciliation with writes disabled. Require zero planned PUTs.
3. **Verify.** In a separate read-only execution, fetch the marker and all listed CSVs into a fresh temporary directory. Verify the complete delivery without access to writer staging or memory. Require the same batch ID, trusted manifest digest, inventory and zero writes.

Review each run before requesting approval for the next. Start the follow-up group only after all three pilot runs pass and the group is approved. Process its four cases serially in each role. Stop the group at the first unexpected result.

## Trust and immutability

- Keep a private plan under ignored `tmp/` with the reviewed revision, artifact hashes, fixed configuration, UTC timestamp, experiment and batch UUIDs, expected paths, sizes and SHA-256 digests. Compute these offline. Pin the same plan across runs. Never learn the trusted digest from the remote marker.
- Derive paths beneath `diagnostics/files_api_v2_recovery/<experiment_uuid>/<case>/` in the existing `lakehouse_lab_dev.metadata.generator_internal` volume. Validate UUID4 values and allowlist roles and cases. Accept no caller-supplied host, token or storage path. Keep diagnostic files outside ingestion discovery.
- Use only workspace [v2 file PUTs](https://docs.databricks.com/api/files/v2/upload-file) with explicit `overwrite=false`. For completed requests, require 204 or a [recognized already-exists 409](../runbooks/files-api-upload.md#what-the-check-does) followed by exact readback. Reuse matching files without a PUT. Never overwrite, rename, truncate or delete a destination.
- Use fresh, query-free [GETs](https://docs.databricks.com/api/files/v2/download-file) with cache revalidation and bounded response sizes. Require 200 and compare length and digest. Count HTTP 404 with `NOT_FOUND` or `RESOURCE_DOES_NOT_EXIST` as absence only after reading a known-good CSV and checking the target's parent. Treat other responses as uncertain. [Databricks API error codes](https://docs.databricks.com/api/workspace/errors)
- Withhold delivery if the marker is absent. Check its raw digest before following any listed path. Use the [existing verifier](../../src/lakehouse_lab/generation/local_storage.py) on the downloaded snapshot to check identity, paths, metadata, counts and checksums. Never repair a batch under an existing marker.

## Cost and operational limits

The revised preflight uses the Free Edition terms as the cost basis and checks compute availability through a single authorized pilot submission. Phase D.2 verified the workspace artifacts. The remaining compute quota and actual network route are unknown. The upload API is in Public Preview. [Pilot preflight](../runbooks/files-api-v2-recovery.md#d3-preflight)

Check workspace access, volume ownership and [privileges](https://docs.databricks.com/aws/en/volumes/privileges) for catalog and schema use and volume reads and writes. Separately approve uploading the reviewed wheel and notebook to a fresh workspace folder with overwrite disabled. Verify both exported SHA-256 digests before requesting execution.

Reuse the [runtime checks](../../src/lakehouse_lab/diagnostics/files_api_runtime.py), scoped Files OAuth and verified TLS. Reject redirects. Cap socket timeouts at ten seconds. Disable automatic request retries.

The approved budget is seven separately approved one-time submissions, including the first inconclusive injection. Use one environment 6 task at a time with 300-second task and run timeouts. Keep one private idempotency token per submission and reconcile uncertain submissions before proceeding. Set `max_retries=0`, `retry_on_timeout=false` and `disable_auto_optimization=true`. Require execution and repair counters of 1 and 0 before authentication. [Jobs request](https://docs.databricks.com/api/jobs/v2/submit-run) · [Environment 6](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six) · [Auto-optimization](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs) · [Dynamic counters](https://docs.databricks.com/aws/en/jobs/dynamic-value-references)

The five-case matrix allows 45 parent directory PUTs and 48 file PUTs, including three partial requests. The five complete fixtures total 23,115 bytes. The first inconclusive injection adds nine directory PUTs and eight file PUT attempts to the experiment total. The resulting limits are 54 directory PUTs and 56 file PUT attempts. These counts exclude artifact uploads, authentication, reads and protocol overhead.

The experiment used all seven approved submissions. The first was inconclusive. Six successful runs covered injection, recovery and independent verification across the two groups.

## Evidence and stop conditions

| Verdict | Required response |
| --- | --- |
| Pass | All expected checkpoints, write counts and independent verifications match. Submit the evidence for Step 1.5.2.4 after both groups pass. |
| Fail | A prefix appears, verified bytes change, a complete file disappears, recovery is blocked or a reader accepts an incomplete delivery. Preserve the root and review the design. |
| Inconclusive | A sample is missing, a response is ambiguous, a guard fails, a timeout occurs or Jobs records another attempt. Stop and review before any further action. |

Report only case, role, checkpoint, byte state, HTTP status, digest match, reader verdict, request counts, elapsed time and sanitized error category. Keep identifiers, URLs, headers, bodies and exception text private. Cleanup requires separate approval. A pass establishes sampled behavior only. It cannot prove the server received a prefix, rule out transient visibility between reads or establish multi-writer safety.

## Managed results

The same pinned plan and corrected artifacts were used throughout the six successful runs. The observer saw the interrupted CSV and both interrupted manifests absent during the pause and after disconnect. Each batch finished at its original paths in a later run. When the transport withheld a successful acknowledgement, recovery verified and reused the exact target. All five replays planned zero further writes.

The independent readers accepted all five batches with 45 GETs and zero PUTs. The six successful runs recorded 45 directory PUTs and 48 file PUT attempts. With the initial inconclusive injection, the experiment used 54 directory PUTs and 56 file PUT attempts. The route and any transient visibility between samples remain unverified. The results cover one writer and synthetic fixtures. Step 1.5.2.4 will review the storage design using this evidence. [CSV pilot](../milestones/01-synthetic-data-generation.md#phase-d3--csv-pilot-passed) · [Follow-up evidence](../milestones/01-synthetic-data-generation.md#phase-d4--follow-up-cases-passed)

## Phase D.1 implementation

The [diagnostic](../../src/lakehouse_lab/diagnostics/files_api_managed_recovery.py), [request builder](../../src/lakehouse_lab/diagnostics/files_api_recovery_plan.py) and [disabled notebook](../../notebooks/diagnostics/06_files_api_v2_recovery.py) implement the three roles. The offline tests cover request framing and closure, both withheld acknowledgements, retained prefixes, malformed plans, digest drift, ambiguous reads and conflicts, budgets, repeated attempts, output redaction and read-only enforcement.

The [local evidence](../milestones/01-synthetic-data-generation.md#phase-d1--local-recovery-diagnostic) describes simulated storage. Notebook 05, production generation, Delta state, dependencies and the delivery contract remain unchanged.
