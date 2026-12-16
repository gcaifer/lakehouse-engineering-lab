# Conditional Files API upload diagnostic

[Notebook 05](../../notebooks/diagnostics/05_files_api_upload.py) defaults to `disabled`. Its [helper](../../src/lakehouse_lab/diagnostics/files_api_upload.py) tests whether duplicate and conflicting creates preserve the first file. The [earlier directory check](files-api-access.md) verified metadata access only. The [managed run](../milestones/01-synthetic-data-generation.md#phase-b--conditional-creation-denied) stopped at HTTP 403 on both task attempts. Only the simulation has completed the full sequence.

## Hold further execution

The submission specified `max_retries=0` and `retry_on_timeout=false`. It omitted the separate `disable_auto_optimization` task field. The [one-time submission reference](https://docs.databricks.com/api/jobs/v2/submit-run) describes failed runs as non-retrying. The [serverless guide](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs) describes additional task attempts under auto-optimization. The returned metadata did not identify the cause of attempt 1.

Before proposing another run, review how to enforce a single attempt, including `disable_auto_optimization=true`. Each attempt chooses a fresh filename and starts its own request budget. An idempotency token protects the submission from duplication but does not constrain attempts within that submission.

The notebook records HTTP status codes without retaining error bodies. Review the effective execution identity and available permission evidence before changing the diagnostic. Do not infer a specific missing privilege, widen access or repeat the write based on HTTP 403 alone.

## Reproduce locally

From the repository root with Python 3.12, run the following offline tests and build the wheel. The tests simulate credentials, TLS and storage.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics/test_files_api_upload.py tests/unit/diagnostics/test_files_api_access.py tests/integration/test_files_api_access_notebook.py
uv build --wheel --out-dir dist/files-api-upload
sha256sum dist/files-api-upload/*.whl notebooks/diagnostics/05_files_api_upload.py
```

Compare the wheel and notebook with the [Phase A hashes](../milestones/01-synthetic-data-generation.md#phase-a--local-conditional-upload-diagnostic). Earlier wheels have the same package version. A version match alone cannot identify the reviewed code.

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
3. Obtain separate approval to upload the wheel and notebook 05 to a fresh workspace folder. Verify both exported artifacts against the reviewed hashes before requesting execution approval.
4. Only after execution approval, use one serverless environment 6 task with a 300-second timeout, no retries and no schedule. Pass `catalog=lakehouse_lab_dev`, `expected_version=0.1.0` and `mode=upload` as task parameters. Leave the notebook default disabled.

## Interpret the evidence

Inspect every attempt for the task key and verify that only attempt 0 ran. Read the printed output from each task export. The notebook source also contains a literal setup failure. A result that reached the upload helper includes `experiment_id` and `http_statuses`. Require a successful task, printed `status=passed`, `stage=verify_conflict`, all six expected entries in `http_statuses` and `verified_reads=3`. Keep each generated `experiment_id` private. Disabled mode performs no test.

On failure the notebook prints the stage and raises a generic error. Stop on an unexpected status, a redirect, a timeout or a digest mismatch. A lost response can leave a file behind. Each new invocation uses a fresh UUID, so repeating the task cannot establish what happened at the previous path. The check never deletes files. Review any inspection or cleanup separately.

A pass covers three completed requests and their reads from one driver. Interrupted transfers, visibility to other readers and recovery after a restart still require separate experiments before [ADR 0007](../decisions/0007-portable-generation-storage.md) can be accepted.
