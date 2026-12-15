# Local generation runbook

Run these commands in Bash from the repository root on Ubuntu. Use one writer per source and trusted local storage. No workspace login, Spark session or network connection is needed after installing the locked environment.

## Prepare the terminal

```bash
uv sync --locked
uv run --locked lakehouse-lab --version
uv run --locked lakehouse-lab generate --help
```

The examples use the Git-ignored `data/` directory. Keep the working directory stable. For another location, pass the same absolute roots on every applicable call.

| Option | Default | Used by |
| --- | --- | --- |
| `--source-system` | `synthetic_field_trials` | Source operations and generation |
| `--state-root` | `data/source_state` | Source operations and generation |
| `--staging-root` | `data/staging` | Generation |
| `--output-root` | `data` | Generation and verification |

Keep private state, request files and staging outside the consumer directories `published/` and `control/`. Use a fictional source name with ASCII letters, digits, underscores or hyphens. Start it with a letter or digit and keep it within 128 characters. Never pass credentials or personal names.

## Initialize once

```bash
uv run --locked lakehouse-lab source init
uv run --locked lakehouse-lab source status
```

Initialization creates 113 reference rows and starts at revision zero. An existing directory is protected. If it already exists, inspect status before deciding how to proceed. A missing state file in an existing source requires investigation. Never reset a continuing source to recover a delivery.

Optional initialization flags include `--crops 2`, `--seasons 2`, `--first-season-year 2024`, `--locations 5`, `--genotypes-per-crop 50` and `--seed 42`. These values are the defaults. The snapshot stores the clean reference records. Repeat any custom initialization seed on the initial generation command. Generation reads the reference dimensions from the snapshot. If you initialized fewer than 50 genotypes per crop, pass a compatible `--genotypes-per-trial` on each generation call.

## Save the request identity before generation

Create a file for each intended delivery. This example uses exclusive creation to protect existing UUIDs. If the file already exists, reuse it for the same request. Choose a fresh filename for a genuinely new request.

```bash
mkdir -p data/requests
uv run --locked python - <<'PYTHON'
from pathlib import Path
from uuid import uuid4

for name in ("initial", "increment", "duplicates"):
    path = Path("data/requests") / f"{name}.id"
    if not path.exists():
        with path.open("x", encoding="ascii") as file:
            print(uuid4(), file=file)
PYTHON
```

Keep these files and a record of the exact generation options across sessions. A UUID alone cannot reconstruct the inputs. A new request UUID can allocate a new batch even if every other option is unchanged.

## Publish the initial delivery

```bash
uv run --locked lakehouse-lab generate \
  --mode initial --request-id "$(cat data/requests/initial.id)" \
  --trials 10 --rows-per-file 1000
```

Expect revision 1 with 7,623 rows in 14 files. Retry the same command to see `already_completed`. Retries verify the original delivery and return its original revision.

## Add two trials

```bash
uv run --locked lakehouse-lab generate \
  --mode incremental --request-id "$(cat data/requests/increment.id)" \
  --trials 2 --rows-per-file 1000
```

Expect revision 2 with 1,502 rows in four files. By default each trial contains 50 genotypes and three replications. Change these with `--genotypes-per-trial` and `--replications`. The default partition limit is 10,000 rows when omitted.

## Inject controlled defects and capture the result

```bash
uv run --locked lakehouse-lab generate \
  --mode incremental --request-id "$(cat data/requests/duplicates.id)" \
  --trials 2 --rows-per-file 1000 \
  --anomaly duplicate_record=0.01 --anomaly-seed 42 \
  --output-format json --log-format json \
  > data/requests/duplicates.json 2>> data/generation.log
```

Check that the command succeeded before reading redirected output. Expect revision 3 with 1,514 rows. Twelve duplicates increase the exported row count. The next clean observation remains `OBS008401`.

Use one `--anomaly NAME=RATE` per distinct scenario. Supply plain decimal fractions from 0 through 1. Omit the flags for clean generation. The default anomaly seed is 42.

- Observation scenarios include `missing_value`, `duplicate_record`, `invalid_identifier`, `invalid_data_type`, `invalid_date`, `broken_reference`, `invalid_trait_value` and `outlier`. Their rates must sum to at most one. The last two consume the available plant height observations.
- `invalid_category` affects locations. Use a positive rate only for initial deliveries.

## Verify independently

The result contains a manifest path relative to the output root. With the default root, use the following command.

```bash
MANIFEST=$(uv run --locked python -c 'import json; print(json.load(open("data/requests/duplicates.json"))["manifest_path"])')
uv run --locked lakehouse-lab verify --manifest "data/$MANIFEST" --output-root data
uv run --locked lakehouse-lab source status --output-format json
```

Verification reads the control manifest and published CSVs. It checks delivery integrity. Agricultural validation and resolution of historical foreign keys belong to ingestion. Status reads private state and leaves it unchanged.

## Recover a pending request

1. Run `source status` with the original source and state root. Compare the pending request and batch UUIDs with your execution records.
2. Resolve any filesystem issue. Preserve staging attempts, state, published files and control manifests.
3. Repeat the exact generation command with the original request UUID, options and roots. The coordinator can regenerate staging and reuse matching immutable files.
4. Check for `resumed` or `already_completed`, then inspect status and verify the returned manifest. If a crash preceded reservation, the first successful execution can report `published`.

Stop on conflicting bytes or damaged history. Preserve evidence and investigate trusted backups. Changing the source name, editing counters or supplying a new UUID can invalidate recovery. Private state 1.0.0 requires the original software pending a separate migration.

## Interpret diagnostics

`--output-format text|json` selects the successful result on stdout. `--log-format text|json` independently selects stderr diagnostics. Defaults are text and INFO. JSON logs contain one event per line with a UTC timestamp. The executable emits one JSON result on success in JSON output mode. Help and version are always text. For strict log collection, invoke the installed `.venv/bin/lakehouse-lab` directly to avoid mixing environment manager diagnostics into stderr.

`--log-level DEBUG|INFO|WARNING|ERROR` filters events. Debug mode also excludes records, anomaly truth, raw arguments, exception details and private paths. Treat request metadata and local logs as private operational data. Keep them out of Git.

| Exit | Meaning | Action |
| ---: | --- | --- |
| 0 | Success, including verified retries | Inspect the returned status |
| 1 | Unexpected failure | Preserve state and investigate before retrying |
| 2 | Invalid arguments or configuration | Check command help, dimensions, seed and rates |
| 3 | Source state error | Inspect initialization, version, expected next mode and state integrity |
| 4 | Request or publication conflict | Compare the original UUID and inputs, then inspect any conflicting files |
| 5 | Delivery integrity failure | Check the manifest location and investigate missing or modified files |
| 6 | Filesystem error | Check permissions, available space and root paths |
| 130 | Interrupted command | Inspect source status before retrying with the original UUID |

See [ADR 0005](../decisions/0005-generation-coordination-and-recovery.md) for recovery boundaries and [ADR 0006](../decisions/0006-cli-and-structured-logging.md) for the CLI contract.
