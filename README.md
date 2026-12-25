# Lakehouse Engineering Lab

How can we trace a trial summary back to individual plot measurements, even when a source sends duplicates or corrections? This personal learning project will explore that question with synthetic agricultural field trials, Apache Spark, Delta Lake and Databricks Free Edition.

**Milestone 0** provides an installable Python package, a packaging test and a CI workflow. Local CSV publication and Databricks filesystem diagnostics are available. Generator deployment and ingestion are planned. No workspace credentials or Java installation are needed for the current checks.

**Sub-milestone 1.1** specifies the [agricultural model](docs/architecture/agricultural-data-model.md), [CSV contract](docs/contracts/csv-source-contract.md) and [generator configuration](docs/milestones/01-synthetic-data-generation.md).

## Run the foundation on Ubuntu

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) (tested with 0.13.15). If the user installation directory is missing from your shell path, run `export PATH="$HOME/.local/bin:$PATH"`. From the repository root, run

```bash
uv python install
uv sync --locked
uv run --locked python -c 'import lakehouse_lab; print(lakehouse_lab.__version__)'
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pytest
```

The first setup needs internet access. The interpreter comes from `.python-version` and the isolated environment lives in `.venv/`. The version check should print `0.1.0`. Use `uv build --wheel` to package the library locally.

## Run the local generator

After `uv sync --locked`, inspect the installed commands.

```bash
uv run --locked lakehouse-lab --version
uv run --locked lakehouse-lab --help
uv run --locked lakehouse-lab generate --help
```

Follow the [local generation runbook](docs/runbooks/local-generation.md) to initialize a source, persist request UUIDs, publish and retry deliveries, inspect status and verify CSV files. Use `--output-format json` for one successful result on stdout and `--log-format json` for structured events on stderr. The CLI uses the same single-writer coordinator as the Python examples below.

## Evaluate filesystem compatibility

The [Databricks filesystem experiment](docs/experiments/0001-databricks-filesystem-compatibility.md) passed all 40 driver probes. The managed volume passed 29, denied hard-link creation and skipped ten dependent probes. A second execution verified the saved fixture, report and state revision.

[Proposed ADR 0007](docs/decisions/0007-portable-generation-storage.md) keeps the local generator intact and evaluates driver staging, a managed volume publisher and Delta-backed source state. The [runbook](docs/runbooks/filesystem-compatibility.md) explains how to reproduce the local baseline.

In the [exclusive publication experiment](docs/experiments/0002-managed-publication.md), a separate serverless execution verified a complete delivery on the managed volume. Closing a shortened file left incomplete bytes under its final name and blocked all three retries. Direct exclusive writes are unsuitable for this publication contract. The local generator continues to use hard links. See the [diagnostic runbook](docs/runbooks/managed-publication.md) for reproduction and interpretation.

The [offline Files API experiment](docs/experiments/0004-files-api-publication.md) compares three simulated receivers. All three interrupted uploads recovered when the receiver discarded partial bytes. Both policies that retained prefixes blocked every retry.

The local OAuth session and the [serverless directory check](docs/runbooks/files-api-access.md) both received HTTP 200 from Files API v3. The first upload submission had two attempts. The [guarded v3 run](docs/milestones/01-synthetic-data-generation.md#phase-b2--guarded-v3-execution) had one attempt and confirmed that the active runtime user owned the volume. All three initial writes returned HTTP 403. Follow-up metadata checks found none of the target files. The denying policy remains unknown.

The [guarded v2 run](docs/milestones/01-synthetic-data-generation.md#phase-b6--guarded-v2-execution) created one synthetic CSV on Databricks with `overwrite=false`. The endpoint rejected an identical duplicate and a same-length conflict. All three reads matched the original 138 bytes by size and SHA-256.

In the [local v2 recovery experiment](docs/experiments/0005-files-api-v2-recovery.md), an independent reader rejected every incomplete delivery. All three interrupted transfers recovered when the simulated receiver discarded incomplete bytes. All six cases that retained a prefix blocked recovery. Both lost acknowledgements were reconciled without rewriting the target.

The managed CSV pilot passed across three Databricks serverless runs. The corrected diagnostic observed the interrupted CSV and completion manifest missing during the upload pause and after disconnect. A later run recovered the batch at the same paths, and an independent reader verified the manifest and all eight CSVs with nine reads and zero writes. The interrupted manifest and lost acknowledgement cases remain pending. [Pilot evidence](docs/milestones/01-synthetic-data-generation.md#phase-d3--csv-pilot-passed)

## Evaluate Delta source state

The [Delta state experiment](docs/experiments/0003-delta-state.md) recovered a pending increment across two Databricks Free Edition runs. The second run verified the original checkpoint and completed the 11-record increment with one guarded update. The final state contains two completed requests and no pending work. These results cover a single writer and temporary driver deliveries. Managed file publication remains unresolved. See the [diagnostic runbook](docs/runbooks/delta-state.md) for the procedure.

## Generate clean records in memory

Sub-milestone 1.2 implements the Python API. After syncing dependencies, run this example from the repository root.

```bash
uv run --locked python - <<'PYTHON'
from lakehouse_lab.generation import GenerationConfig, generate_dataset

data = generate_dataset(GenerationConfig(seed=42))
print(len(data.trials), len(data.plots), len(data.observations))
PYTHON
```

Expected output is `10 1500 6000`. With the same runtime and generator, the seed reproduces the agricultural records. For exact batch replay, also supply a fixed UUID and a UTC datetime at whole-second precision. See the [generation notes](docs/milestones/01-synthetic-data-generation.md) for constraints. The example writes no files and needs no workspace access.

## Inject reproducible data quality issues in memory

Sub-milestone 1.3 adds an optional second step. Run from the repository root after setup.

```bash
uv run --locked python - <<'PYTHON'
from lakehouse_lab.generation import (
    AnomalyConfig, GenerationConfig, generate_dataset, inject_anomalies,
)

clean = generate_dataset(GenerationConfig())
settings = AnomalyConfig(enabled=True, seed=42, missing_value=0.02, duplicate_record=0.01)
result = inject_anomalies(clean, settings)
print(len(clean.observations), len(result.dataset.observations), len(result.manifest))
PYTHON
```

Expected output is `6000 6060 180`. The 120 missing values replace fields. The 60 duplicates add rows. Pass only `result.dataset` to serialization. Keep `result.manifest` private to evaluation tests. See [ADR 0002](docs/decisions/0002-source-records.md) for the conversion boundary.

## Stage an initial CSV batch locally

Stage 1.4.1 writes the eight entities to a fresh batch directory under the Git-ignored staging root. Run from the repository root.

```bash
uv run --locked python - <<'PYTHON'
from lakehouse_lab.generation import (
    GenerationConfig, generate_dataset, serialize_dataset, to_source_records,
)

source = to_source_records(generate_dataset(GenerationConfig()))
result = serialize_dataset(source, "data/source_files/staging", rows_per_file=1000)
print(result.batch_directory)
print(len(result.files), result.record_count)
PYTHON
```

Expect 14 files and 7,623 data records. Each run with a new UUID creates a separate directory. For anomaly tests, pass the injection result's `dataset` alone. Reusing an existing batch directory raises `FileExistsError`. Staged files are working copies. Consumers should discover only verified completion manifests.

## Publish and verify a local initial batch

This example uses temporary storage and removes it on exit. Stage 1.4.2 assumes a single publisher on a local filesystem with hard links.

```bash
uv run --locked python - <<'PYTHON'
from pathlib import Path
from tempfile import TemporaryDirectory

from lakehouse_lab.delivery import verify_batch
from lakehouse_lab.generation import (
    GenerationConfig, generate_dataset, prepare_batch, publish_batch,
    serialize_dataset, to_source_records,
)

with TemporaryDirectory() as directory:
    root = Path(directory)
    source = to_source_records(generate_dataset(GenerationConfig()))
    staged = serialize_dataset(source, root / "staging", rows_per_file=1000)
    prepared = prepare_batch(staged)
    result = publish_batch(prepared.batch_directory, root)
    verified = verify_batch(result.manifest_path, root)
    print(result.status, result.files_published, verified.record_count)
    retry = publish_batch(prepared.batch_directory, root)
    print(retry.status, retry.files_reused)
PYTHON
```

Expect `published 14 7623` followed by `already_published 14`. To resume after interruption with retained staging, call `publish_batch` on the prepared batch directory again. Do not rerun serialization into the same directory. Independent verification needs only the completion path and output root. See [ADR 0003](docs/decisions/0003-immutable-batch-publication.md) for limitations.

## Inspect a pending ID reservation

Step 1.4.3.1 implements private state storage. This example reserves clean IDs in a temporary directory and reloads the same request. It creates no trials, CSVs or deliveries.

```bash
uv run --locked python - <<'PYTHON'
from tempfile import TemporaryDirectory
from uuid import uuid4

from lakehouse_lab.generation import GenerationConfig
from lakehouse_lab.generation.state import ReservationConfig
from lakehouse_lab.generation.state_store import StateStore

with TemporaryDirectory() as root:
    config = GenerationConfig()
    store = StateStore(root, config.source_system)
    store.initialize(config)
    request_id = uuid4()
    pending = store.reserve(request_id, ReservationConfig(config))
    reopened = StateStore(root, config.source_system)
    assert reopened.reserve(request_id, ReservationConfig(config)) == pending
    print(pending.identifiers.stop)
PYTHON
```

Expect `NextIdentifiers(trial=11, plot=1501, observation=6001)`. These are the proposed next counters. The committed counters stay at one until a verified transition. See [ADR 0004](docs/decisions/0004-persistent-source-state.md).

## Run and retry three local deliveries

Initialize a fresh source once. Save each logical request UUID before executing it. Retry with that UUID, identical configuration and the same roots. This example uses fixed request IDs inside a temporary directory so the entire experiment is disposable.

```bash
uv run --locked python - <<'PYTHON'
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from lakehouse_lab.generation import GenerationConfig, execute_generation
from lakehouse_lab.generation.state import ReservationConfig
from lakehouse_lab.generation.state_store import StateStore

with TemporaryDirectory() as directory:
    root = Path(directory)
    initial = GenerationConfig()
    store = StateStore(root / "private", initial.source_system)
    store.initialize(initial)
    first = ReservationConfig(initial, rows_per_file=1000)
    later = ReservationConfig(replace(initial, trials=2), mode="incremental",
                              rows_per_file=1000)
    for key in (1, 1, 2, 2, 3, 1):
        result = execute_generation(
            request_id=UUID(int=key),
            config=first if key == 1 else later,
            state_root=root / "private",
            staging_root=root / "staging",
            output_root=root / "delivery",
        )
        print(key, result.status, result.revision, result.file_count, result.record_count)
    print("Current revision", store.load()[0].revision)
PYTHON
```

Expected output

```text
1 published 1 14 7623
1 already_completed 1 14 7623
2 published 2 4 1502
2 already_completed 2 4 1502
3 published 3 4 1502
1 already_completed 1 14 7623
Current revision 3
```

The last retry returns the original revision of request 1. Each increment adds two trials, 300 plots and 1,200 observations. Consumers need the initial reference tables to resolve parent keys.

If execution stops after reservation, repeat the same call. A successful recovery returns `resumed` when it finishes pending work or `already_completed` when the state commit had succeeded. Conflicting inputs and damaged completed deliveries raise errors. Keep the original state and delivery directories for investigation.

The [local recovery tests](tests/integration/test_storage_recovery.py) simulate timeouts before and after writes. Run `uv run --locked pytest tests/integration/test_storage_recovery.py -v` to see how the saved reservation, published files and completion history determine the retry result.

Use one local writer and stable roots. Private state format 2.0.0 rejects older state without modifying it. Keep legacy sources with their original software until migration is available. See [ADR 0005](docs/decisions/0005-generation-coordination-and-recovery.md).

## Repository guide

- `src/lakehouse_lab/` contains the package and its `generation/` modules. `tests/unit/` covers packaging and generation.
- The [local entry point](src/lakehouse_lab/generation/coordinator.py) supplies [StateStore](src/lakehouse_lab/generation/state_store.py) and [LocalBatchPublisher](src/lakehouse_lab/generation/local_storage.py) to the coordinator through two [storage protocols](src/lakehouse_lab/generation/storage.py).
- The [experimental Delta row](src/lakehouse_lab/diagnostics/delta_state.py) shares the [JSON codec](src/lakehouse_lab/generation/state_codec.py) with local storage. Run `uv run --locked pytest -q tests/integration/test_delta_state_model.py` to compare two deliveries against the original state bytes without Spark.
- `pyproject.toml` defines dependencies and quality rules. Keep `uv.lock` under version control.
- [CI](.github/workflows/ci.yml) checks pull requests into main and pushes to main. It has no deployment step.
- [Architecture](docs/architecture/overview.md) explains the planned data flow and [ADR 0001](docs/decisions/0001-modular-python-architecture.md) records the package boundary.
- [Foundation results](docs/milestones/00-project-foundation.md) record the original workspace inventory.

## Roadmap and costs

1. Generate immutable CSV deliveries, preserve raw Bronze records, validate in Silver and summarize in Gold.
2. Handle incremental corrections and retries, then add orchestration, deployment controls and operational metrics.
3. Compare streaming and declarative pipelines, measure performance and evaluate local Spark portability.

Use only synthetic or public inputs. Keep local deliveries under ignored `data/`. Use [standard public GitHub runners](https://docs.github.com/en/billing/concepts/product-billing/github-actions) and bounded [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) runs within quotas. Avoid paid infrastructure, trials and continuous compute. The generator job has not been deployed.

## License

This project is available under the [MIT License](LICENSE).
