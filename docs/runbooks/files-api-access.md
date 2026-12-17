# Files API directory access diagnostic

The [notebook](../../notebooks/diagnostics/04_files_api_access.py) asks whether a serverless driver can authenticate to the regional Files API v3 endpoint and read metadata for the existing development volume. It starts disabled. The [request helper](../../src/lakehouse_lab/diagnostics/files_api_access.py) supports one directory `HEAD`. It cannot list, download, upload or delete files.

## Evidence so far

The read-only workspace assessment confirmed that the Files API v3 setting was enabled and the local profile owned the development catalog, schema and diagnostic volume. From the local CLI session, the regional v3 directory check returned HTTP 200 without a redirect. The v2 metadata check also succeeded.

The [one-time serverless run](../milestones/01-synthetic-data-generation.md#publication-follow-up--serverless-directory-access-verified) independently verified runtime OAuth with the requested `files` scope and certificate-verified TLS. The regional directory request returned HTTP 200 without a redirect. The task succeeded on its first attempt.

The [local publication experiment](../experiments/0004-files-api-publication.md) simulated interrupted writes. A successful metadata check cannot establish upload permissions, atomic publication, recovery behavior or cost. The [networking guide](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management) distinguishes same-region traffic from public-internet and cross-region egress. An endpoint's region alone does not establish the route.

## Reproduce the offline checks

Use a separate checkout at `bbc7964` to reproduce the Phase B.4 wheel with Python 3.12. Later revisions include additional diagnostics and produce a different wheel.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics/test_files_api_access.py tests/integration/test_files_api_access_notebook.py
uv build --wheel --out-dir dist/files-api-v2-guarded-upload
sha256sum dist/files-api-v2-guarded-upload/*.whl notebooks/diagnostics/04_files_api_access.py
```

The tests simulate widgets, SDK responses, TLS and HTTP. They need no Databricks installation or credentials. Notebook 04 shares the [runtime authentication helper](../../src/lakehouse_lab/diagnostics/files_api_runtime.py) with notebook 05. Its only storage operation remains a v3 directory `HEAD`. Compare the current pair with the [Phase B.4 hashes](../milestones/01-synthetic-data-generation.md#phase-b4--local-v2-diagnostic). The [earlier managed check](../milestones/01-synthetic-data-generation.md#publication-follow-up--serverless-directory-check-prepared-locally) used the notebook and wheel from `96aefcc`. Both builds identify as `0.1.0`.

## How the notebook works

1. Check Python 3.12, the development catalog and the installed package version. Disabled mode returns before importing the package or SDK.
2. Use [notebook authentication](https://docs.databricks.com/aws/en/dev-tools/sdk-python) to read the current metastore assignment and summary. Require a matching metastore and AWS workspace. Derive the [regional storage hostname](https://docs.databricks.com/aws/en/volumes/files-api/) from the workspace ID and region. No widget accepts a hostname, path or credential.
3. Establish a certificate-verified TLS connection. Request only the `files` scope through the SDK's [runtime OAuth provider](https://github.com/databricks/databricks-sdk-py/blob/v0.122.0/databricks/sdk/credentials_provider.py#L186-L216). Require the same workspace host for both SDK configurations. Stop if exchange fails. Never copy the local profile or paste a token into the notebook.
4. Send one [directory metadata request](https://docs.databricks.com/api/files/v3/get-directory-metadata) for `/Volumes/lakehouse_lab_dev/metadata/generator_internal/`. Require HTTP 200 without a `Location` header. The helper uses a 10-second socket timeout, follows no redirects and never retries the directory request. SDK metadata and OAuth calls are separate operations.

## Reproduce the managed check

Upload and execution need separate approvals. Confirm that the proposed run is within [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and has zero additional cost before running it. Verify the uploaded bytes against the reviewed hashes. Use the reviewed wheel with a single CPU task in [serverless environment 6](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six). Set the run and task timeouts to 300 seconds and disable automatic retries. No Spark action, SQL warehouse, saved job or schedule is required.

| Widget | Value for an approved run |
| --- | --- |
| `catalog` | `lakehouse_lab_dev` |
| `expected_version` | `0.1.0` |
| `mode` | `probe` |

For an interactive check, set widget behavior to **Do Nothing**, set mode last and run the final cell once. Return to `disabled` afterwards. For a one-time submission, pass the values as notebook parameters.

## Interpret the result

Check both the task state and the printed JSON. Disabled mode can also finish successfully. An exported notebook may include the literal `{"status": "disabled"}` in its source. For a pass, require a successful task and one output with `status=passed`, `stage=head`, `http_status=200` and a numeric `duration_ms`.

The notebook prints a short JSON result. A failure also raises a generic error so the task cannot silently report success. When available, `duration_ms` covers the regional check including TLS and OAuth, excluding the earlier metastore calls. Keep raw platform logs and all private identifiers outside Git.

| Stage | What to check if it fails |
| --- | --- |
| `setup` | Mode, Python version, catalog and reviewed wheel |
| `runtime` | SDK availability, notebook authentication and AWS workspace host |
| `metadata` | Access to both metastore calls, matching assignment and valid region |
| `tls` | Regional endpoint reachability and certificate verification |
| `oauth` | Runtime OAuth support, requested scope and matching workspace |
| `head` | Directory access, HTTP status or unexpected redirect |

Stop on any failed stage. Do not widen scopes, bypass certificate checks, follow a redirect or attempt a write to diagnose an access failure.
