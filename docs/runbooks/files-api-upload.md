# Conditional Files API upload diagnostic

[Notebook 05](../../notebooks/diagnostics/05_files_api_upload.py) defaults to `disabled`. Its [helper](../../src/lakehouse_lab/diagnostics/files_api_upload.py) tests whether duplicate and conflicting creates preserve the first file. The [earlier directory check](files-api-access.md) verified metadata access only. The [managed run](../milestones/01-synthetic-data-generation.md#phase-b--conditional-creation-denied) stopped at HTTP 403 on both task attempts. Only the simulation has completed the full sequence.

## Hold further execution

The submission specified `max_retries=0` and `retry_on_timeout=false`. It omitted the separate `disable_auto_optimization` task field. The [one-time submission reference](https://docs.databricks.com/api/jobs/v2/submit-run) describes failed runs as non-retrying. The [serverless guide](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs) describes additional task attempts under auto-optimization. The returned metadata did not identify the cause of attempt 1.

The original notebook discarded the error body. The submitting user owned the catalog, schema and volume. Run metadata did not independently confirm the runtime identity or the denying policy. The reviewed Phase B artifacts lack the safeguards below. Leave them disabled.

## Local safeguards

The [request builder](../../src/lakehouse_lab/diagnostics/files_api_submission.py) constructs a dictionary in memory. It performs no submission. It requests one task, sets `max_retries=0`, `retry_on_timeout=false` and `disable_auto_optimization=true`, and uses the supplied private UUID as an idempotency token. Reuse that UUID when reconciling an uncertain submission. The token cannot control attempts within a run.

Notebook 05 starts disabled. Its new mode is `guarded_upload`. The previous notebook rejects this mode, and the new notebook rejects the old `upload` mode. Leave the counter widgets blank during setup. Jobs supplies both [dynamic values](https://docs.databricks.com/aws/en/jobs/dynamic-value-references) as strings.

| Parameter | Job reference | Only accepted value |
| --- | --- | --- |
| `execution_count` | `{{task.execution_count}}` | `1` |
| `repair_count` | `{{job.repair_count}}` | `0` |

Missing, malformed, unresolved or repeated counts stop the notebook at `attempt` before SDK setup. Never supply literal counters to force a pass. This check depends on Jobs resolving the counters correctly. It cannot prevent a separate submission or a manually supplied first-attempt value. The Jobs API's zero-based `attempt_number` is a different field.

The runtime SDK compares the [active user](https://docs.databricks.com/api/workspace/currentuser/me) with the [managed volume owner](https://docs.databricks.com/api/workspace/volumes/read) in memory. The volume name, type and metastore must also match. An unavailable identity or a mismatch stops the check at `identity` before the Files API token exchange. The report includes only the comparison result when available. Matching the owner is a conservative check for this personal workspace. It does not establish the permissions of the exchanged token.

For an unexpected HTTP error, the helper accepts JSON or problem JSON, reads at most 4,097 bytes to enforce a 4 KiB limit and maps known top-level `error_code` or `error` values to fixed labels. For example, `PERMISSION_DENIED` becomes `permission_denied`. Unknown, malformed, unreadable and oversized errors yield `unclassified`. The report excludes usernames, response bodies, headers, exception text and tokens. A category alone cannot identify a missing grant.

## Reproduce locally

From the repository root with Python 3.12, run the following offline tests and build the wheel. The tests simulate credentials, TLS and storage.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics/test_files_api_{access,upload,submission}.py tests/integration/test_files_api_access_notebook.py
uv build --wheel --out-dir dist/files-api-guarded-upload
sha256sum dist/files-api-guarded-upload/*.whl notebooks/diagnostics/05_files_api_upload.py
```

Compare the wheel and notebook with the [Phase B.1 hashes](../milestones/01-synthetic-data-generation.md#phase-b1--local-upload-safeguards). Earlier wheels have the same package version. A version match alone cannot identify the reviewed code.

## What the check does

The notebook checks Python 3.12, the development catalog and the installed version. The [runtime helper](../../src/lakehouse_lab/diagnostics/files_api_runtime.py) validates the AWS workspace and metastore and derives the regional hostname. It requests the `files` OAuth scope only after TLS connects. No parameter accepts a credential, host, filename, path or payload.

The check creates a fresh UUID and prepares a synthetic batch in temporary driver storage. It validates the 138-byte crop CSV against its inventory before sending any file. The only remote target is `/Volumes/lakehouse_lab_dev/metadata/generator_internal/files-api-upload-<uuid>.csv`. No delivery manifest is published.

Every [single-request PUT](https://docs.databricks.com/api/files/v3/upload-file) includes the byte length and `If-None-Match: *`. This [precondition](https://docs.databricks.com/aws/en/volumes/files-api/) should reject an occupied name with HTTP 412. After each expected response a separate [GET](https://docs.databricks.com/api/files/v3/download-file) requests revalidation and checks the size and SHA-256 against the original inventory.

| Step | PUT body | Expected PUT | Expected GET |
| --- | --- | --- | --- |
| `create` | Original crop CSV | 200 | 200, original bytes |
| `duplicate` | Identical CSV | 412 | 200, original bytes |
| `conflict` | Same length, different crop ID | 412 | 200, original bytes |

A complete check sends 414 bytes of PUT bodies and reads 414 bytes of expected CSV content. These figures exclude protocol overhead, error responses, metadata calls and authentication. They do not measure network billing.

Per attempt, the helper opens at most six HTTPS connections to the Files API and never follows redirects or retries a request. Each socket timeout is at most 10 seconds. A 60-second budget is checked between operations, starting before fixture preparation and after workspace metadata lookup. An in-flight call can outlast the budget. Use a separate task timeout for an overall limit.

## Before any managed run

1. Confirm the personal [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and zero additional cost for the proposed route. [Networking guidance](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management) distinguishes same-region traffic from public-internet and cross-region egress. A regional hostname and a small file do not establish the route. Stop if cost is uncertain.
2. Verify the existing internal volume and [required privileges](https://docs.databricks.com/aws/en/volumes/privileges) for the execution identity. These include `USE CATALOG`, `USE SCHEMA`, `READ VOLUME` and `WRITE VOLUME`. Stop if any are missing.
3. Obtain separate approval to upload the wheel and notebook 05 to a fresh workspace folder under the user's project diagnostics directory named `files-api-guarded-upload-<revision>`. Verify both exported artifacts against the reviewed hashes before requesting execution approval.
4. Only after execution approval, use `build_upload_submission(artifact_directory=folder, submission_id=key)` with the verified workspace folder and a privately retained UUID4. Keep the returned request private because its paths contain the workspace username. Use the complete request for one serverless environment 6 task with 300-second run and task timeouts. Do not override the parameters or configure a schedule.

## Interpret the evidence

Inspect every attempt for the task key and verify that only attempt 0 ran. Read the printed output from each task export and exclude literals in the notebook source. Require a successful task, printed `status=passed`, `owner_match=true`, `stage=verify_conflict`, all six expected entries in `http_statuses`, `error_category=null` and `verified_reads=3`. Keep each generated `experiment_id` private. Disabled mode performs no test.

On failure the notebook prints the stage and raises a generic error. Stop on an unexpected status, a redirect, a timeout or a digest mismatch. A lost response can leave a file behind. Each new invocation uses a fresh UUID, so repeating the task cannot establish what happened at the previous path. The check never deletes files. Review any inspection or cleanup separately.

A pass covers three completed requests and their reads from one driver. Interrupted transfers, visibility to other readers and recovery after a restart still require separate experiments before [ADR 0007](../decisions/0007-portable-generation-storage.md) can be accepted.
