# Delta source state diagnostic

This experiment asks whether one writer can recover a synthetic reservation in a second execution. The [notebook](../../notebooks/diagnostics/03_delta_state.py) starts disabled. The [managed results](../experiments/0003-delta-state.md) cover the probe and a separate recovery execution. [ADR 0007](../decisions/0007-portable-generation-storage.md) remains proposed.

## Run the offline checks

Use Python 3.12 from the repository root.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics/test_delta_state.py tests/integration/test_delta_state_model.py tests/integration/test_delta_experiment.py
```

The [integration tests](../../tests/integration/test_delta_experiment.py) simulate widgets and the Spark SQL interface. Each statement opens a fresh connection to the same temporary SQLite database. The adapter strips the catalog, schema and Delta provider, maps null-safe equality and string casts to SQLite syntax, and passes timestamps through as integer microseconds. It checks predicate behavior, including a mismatch in each individual guard. Only managed runs exercise Spark parameter binding, timestamp conversion and Delta transactions.

## Reproduce the local artifacts

Use the source at `a11d443` and uv 0.13.15. Build in a dedicated directory because earlier experiments use the same wheel filename. The wheel stays outside Git.

```bash
uv sync --locked
uv build --wheel --out-dir dist/delta-state
wheel=dist/delta-state/lakehouse_lab-0.1.0-py3-none-any.whl
sha256sum "$wheel" notebooks/diagnostics/03_delta_state.py
uv run --offline --isolated --no-project --python 3.12 --with "$wheel" python -I -c \
  'from lakehouse_lab.diagnostics.delta_experiment import run_delta_experiment'
```

Compare both digests against the [recorded values](../milestones/01-synthetic-data-generation.md#step-1523c--local-delta-artifacts). The final command checks that an isolated Python interpreter can import the installed diagnostic. The separate notebook validation used simulated widgets and SQL with a temporary SQLite database shared across processes. Keep the original probe digest for both recovery and replay.

## Scope and safeguards

- Use a single writer. Each experiment owns one table in `lakehouse_lab_dev.metadata` named `generator_state_experiment_<uuid_hex>`. The suffix is the 32 lowercase hexadecimal digits of the experiment UUID. The source is `diag_<uuid_hex>`. A collision stops creation. There is no replacement or automatic deletion.
- The [SQL adapter](../../src/lakehouse_lab/diagnostics/delta_sql.py) binds values with [named parameter markers](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-parameter-marker). It checks for an empty table before inserting. These are two statements, so initialization depends on serialized access. Each read requests up to two rows to detect ambiguity.
- One [conditional update](https://docs.databricks.com/aws/en/sql/language-manual/delta-update) changes state and projections together. It compares source, format, revision, transition version, pending identity or absence, both documents and their digests. UTC update time is audit metadata. It is excluded from the checkpoint digest.
- The [experiment](../../src/lakehouse_lab/diagnostics/delta_experiment.py) publishes and verifies synthetic batches in temporary driver directories before planning completions. Those directories disappear after verification. There is no volume delivery or ingestion signal.
- Each phase allows at most 24 SQL calls and checks a 300-second deadline before each call. An in-flight call can outlast the deadline. Use a separate execution timeout. Never configure automatic retries, schedules or a SQL warehouse for this diagnostic.

## Verify workspace artifacts

For an approved upload, use a fresh folder in the workspace home and leave overwrite disabled. Use the [workspace CLI](https://docs.databricks.com/aws/en/dev-tools/cli/reference/workspace-commands) to import the wheel as `RAW` and the notebook as `SOURCE` with language `PYTHON`. Confirm the object types with `get-status`. Export the wheel with `AUTO` and the notebook with `SOURCE` into a temporary directory. Compare the exported bytes and both SHA-256 digests with the reviewed artifacts before any execution. Keep workspace paths private.

## Prepare managed executions

Artifact preparation, upload, table creation with the probe, recovery and cleanup require separate approvals. Before any managed run, confirm the development schema, permissions, remaining [Free Edition quota](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and zero additional cost. Stop if any requirement is uncertain. Use separate Python 3.12 serverless executions with the same reviewed wheel and notebook. Verify both artifact hashes since multiple builds can share the package version.

The probe used a [one-time submission](https://docs.databricks.com/api/workspace/jobs/submit) in [serverless environment 6](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/six) with a 600-second timeout and no retries. Supply the widget values as notebook parameters for that run only. Use a separate idempotency token per approved phase. Save the original printed probe summary privately from the completed task export. Check the experiment ID, passed checks, transition version and revision before using the checkpoint.

When inspecting a task export, select the printed JSON by experiment UUID and mode. Expect DS-01 through DS-10 and DS-15 for the probe, then DS-11 through DS-15 for recovery. A missing result in a local parser warrants another look at the same export before considering another execution.

For interactive setup, set widget behavior to **Do Nothing** before changing values. Select the mode last and run the final cell once. Return to `disabled` after each execution.

| Widget | Probe | Recover |
| --- | --- | --- |
| `catalog` | `lakehouse_lab_dev` | Same |
| `expected_version` | `0.1.0` | Same |
| `experiment_id` | Fresh canonical lowercase UUIDv4 with hyphens, saved privately before execution | Exact same UUID |
| `checkpoint_sha256` | Empty | Original probe output `state_sha256` as 64 lowercase hex digits |
| `mode` | `probe` | `recover` |

## Interpret the evidence

| Check | Expected observation |
| --- | --- |
| DS-01–04 | Create the table, initialize once, reject repeated initialization before a second insert and reload matching documents. |
| DS-05–07 | Reserve A, reuse its pending row and reject a competing request in Python. |
| DS-09, then DS-08 | Verify and complete A with 28 records. Submit the original version-zero update again and confirm the row stays at version 2. |
| DS-10 | Reserve B, disregard the write response and reload version 3, revision 1. Leave B pending. |
| DS-12, then DS-11 | Reconstruct the checkpoint from the synthetic fixture and compare its digest. Verify B with 11 records, complete once and reload version 4, revision 2. A repeat recovery must validate the completed state using reads only. |
| DS-13–14 | Reject a corrupted document and duplicate rows injected in memory. Preserve the stored table. |
| DS-15 | Record the SQL operations, response outcomes, elapsed milliseconds and final UTF-8 document sizes for the phase. |

The notebook disregards update acknowledgements and verifies the result by reading the row. The tests additionally inject a Python timeout before and after a write. A timeout with an unconfirmed result stops the phase. Other SQL errors stop immediately. If a run fails, preserve the UUID and any original probe digest privately. Inspect the retained state under separate approval before repeating any operation. Never force a pass by editing the table or replacing the original checkpoint.

Keep raw output outside Git. For evaluation, record aggregate timings and sizes, the number of SQL calls, available quota observations and any failures. Logical JSON bytes and client timings alone cannot establish physical storage, platform cost or crash durability.
