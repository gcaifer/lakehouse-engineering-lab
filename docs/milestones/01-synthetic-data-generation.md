# Milestone 1 — Synthetic agricultural data generation

## 1.1 Domain and source contracts · 2026-12-15

The [eight-entity model](../architecture/agricultural-data-model.md) and [CSV contract v1.0.0](../contracts/csv-source-contract.md) specify a fictional field trial source. This step covers documentation only. No generator, datasets, ingestion code or workspace resources were created.

### Design choices

Separate crop and season records add two joins compared with embedding labels on trials. They let us test broken references and vary the season calendar independently. A long observation table lets a new trait reuse the same measurement columns. Consumers must join the trait dictionary to interpret units. Four measurements on one plot count as four observation rows and one experimental unit.

A primary key detects a repeated source ID. A second ID with the same plot, trait and day still violates the measurement grain. Later tests should cover both cases independently. Completion manifests handle multi-file readiness, while record validation handles agricultural quality.

### Initial generation specification

The table covers the full milestone. GenerationConfig currently accepts the initial generation fields through replications. The four traits are fixed. AnomalyConfig owns the quality settings. The serializer accepts rows_per_file.

| Parameter | Default | Constraint |
| --- | --- | --- |
| mode | initial | Full delivery first. Incremental requires existing source state |
| source_system | synthetic_field_trials | Nonempty stable namespace |
| seed | 42 | Integer controlling pseudorandom choices |
| batch_id | New UUID | Supply a fixed UUID for isolated replay tests |
| generated_at | Current UTC second | Supply an explicit UTC instant for exact replay |
| crops | 2 | Select one or both defined crops |
| first_season_year | 2024 | Positive integer. The final season must end by 9999 |
| seasons | 2 | Positive integer, distinct non-overlapping calendars |
| locations | 5 | Positive integer, fictional names only |
| genotypes_per_crop | 50 | Positive integer |
| trials | 10 | Positive integer, each assigned one crop, season and site |
| genotypes_per_trial | 50 | Positive integer bounded by genotypes_per_crop |
| replications | 3 | Positive integer per selected genotype |
| traits_per_plot | 4 | Fixed at the four v1 traits for the initial delivery |
| rows_per_file | 10000 | Positive integer, split each entity independently |
| AnomalyConfig.enabled | false | Boolean, false disables every anomaly rate |

For each trial choose distinct genotypes of the matching crop. Place each once per replication, with distinct plot numbers. Generate one observation per specified trait per plot. The default clean batch contains 2 crops, 2 seasons, 5 locations, 100 genotypes, 10 trials, 1,500 plots, 4 traits and 6,000 observations. That totals **7,623 data rows**, excluding headers.

For reproducibility, fix all inputs, source state, generator and Python versions. Compare CSV bytes across separate empty roots. A seed alone cannot fix timestamps or UUIDs. For incremental batches, persist identifier allocation and reuse parent IDs. Reject incremental mode until that state is available. The local coordinator recovers pending requests from persisted source state.

### Anomaly controls

Rates default to zero. Accept fractions in [0, 1] with a combined rate ≤ 1 per target entity. For each scenario take the floor of the clean target count times the rate. Sample without replacement across scenarios within an entity. Reject infeasible selections. Apply corruption after validating clean records.

| Parameter | Target | Expected behavior |
| --- | --- | --- |
| missing_value | Observation value | Required null goes to quarantine |
| duplicate_record | Observation | Append an exact duplicate for deduplication |
| invalid_identifier | Observation ID | Reject malformed ID |
| invalid_category | Location region | Reject value outside the defined set |
| invalid_data_type | Observation value | Preserve unparseable text for quarantine |
| invalid_date | Observation date | Reject impossible calendar date |
| invalid_trait_value | Observation value | Quarantine invalid numeric measurement |
| outlier | Observation value | Retain admissible measurement with warning |
| broken_reference | Observation plot ID | Reject well-formed ID absent from plots |

Only duplicate injection increases the row count. For example, a 1% duplicate rate on 6,000 observations adds 60 rows. Keep expected classifications in a separate test-only artifact inaccessible to ingestion.


## 1.2 Deterministic generation · 2026-12-15

Call `generate_dataset(GenerationConfig(...))` from `lakehouse_lab.generation`. See the [runnable example](../../README.md). Validation rejects unsupported modes and invalid settings before generation. Each call returns a frozen dataset containing tuples of frozen records. Metadata lives on the clean dataset and is appended to individual rows during source conversion.

### Replay and relationships

- Pass a Python UUID for batch_id and a timezone-aware datetime with zero UTC offset and no fractional seconds for generated_at. Omitting them requests a fresh UUID and the current UTC second on each call.
- Four independent Python Random instances use stable string seeds combining the integer seed and stage name. Changing the number of location draws cannot shift the plot allocation stream. Changes to parent records can still affect downstream results. Pin the runtime and implementation for exact replay.
- One crop selects soybean. Two include maize. Seasons span September through August. Each trial independently samples its crop, season and location, so coverage of every combination is not guaranteed. Planting occurs 0–90 days into the season and harvest follows 110–160 days later.
- Select distinct entries from the trial crop once and shuffle the same set within each replication. Number plots from one per trial and allocate unique plot IDs across the batch. IDs restart for each independent initial dataset. Incremental generation needs persistent allocation.

### Synthetic measurement assumptions

| Trait | Soybean | Maize |
| --- | --- | --- |
| Grain yield (kg/ha) | 2000–5500 | 4000–14000 |
| Grain moisture (%) | 10–20 | 12–30 |
| Plant height (cm) | 60–140 | 150–350 |
| Days to flowering | 30–75 | 45–90 |

Continuous draws use symmetric triangular distributions with a midpoint mode, then round to two decimal places before Decimal construction. Flowering uses uniform whole days. Yield and moisture share the harvest date. Height uses a day strictly inside the trial. Flowering occurs the sampled number of days after planting.

These bounds are simulation choices. They do not establish agricultural validity thresholds or model genotype effects. Memory grows with the number of records. Use modest volumes until a streaming publication strategy is evaluated.

### Local verification

The 31-test suite passed, including the package test, validation failures, reference integrity, replication coverage, measurement timing and bounds, fixed replay and default record counts. Separate checks matched the eight model layouts to the CSV headers and reproduced a fixed batch from the wheel in two Python processes with different hash seeds. No files containing generated records were written.

## 1.3 Configurable anomalies · 2026-12-15

The [example](../../README.md) uses the same clean generator. Pass its result and an independent AnomalyConfig to inject_anomalies. Disabled injection still returns textual source rows, with an empty manifest. See [ADR 0002](../decisions/0002-source-records.md) for alternatives.

### Selection and reproducibility

Use integer, float or Decimal rates. The injector interprets the decimal spelling as an exact fraction and floors each count independently. This yields 29 selections for 0.29 of 100. Bernoulli draws would vary the count and complicate tests. A nonzero fraction can yield zero events on a small table.

Fix the ordered clean input, delivery metadata, Python runtime, implementation, settings and anomaly seed for exact replay. The seed defaults to 42. Location and observation selection use independent local streams. The two height rules share a limited pool of TRT003 records. Counts use all observations as the denominator. Reserve distinct height rows first, then shuffle remaining rows for the other scenarios. Reject requests beyond capacity. In the default batch only 1,500 of 6,000 observations are heights.

### Example evaluation batch

| Scenario | Rate | Events | Injected change |
| --- | ---: | ---: | --- |
| missing_value | 0.02 | 120 | Null measurement |
| duplicate_record | 0.01 | 60 | Append an independent exact copy |
| invalid_identifier | 0.005 | 30 | Replace observation ID with INVALID- plus a sequence |
| invalid_category | 0.20 | 1 | UNKNOWN_REGION in one of five locations |
| invalid_data_type | 0.01 | 60 | Literal abc |
| invalid_date | 0.005 | 30 | Literal 2025-02-30 |
| invalid_trait_value | 0.01 | 60 | Height of -25.00 cm |
| outlier | 0.01 | 60 | Height of 500.00 cm |
| broken_reference | 0.005 | 30 | Formatted plot ID absent from this initial batch |

The full example produced 451 events and 7,683 rows, including 6,060 observations. The synthetic outlier is a warning case. It does not establish a scientific cutoff.

### Evaluation boundary

Each manifest entry stores the batch, entity, original ID, scenario, column, before and after values, expected action and zero-based input and output indices within that entity. For a duplicate the output index points to the appended copy and column and value fields are null. Sorting can change these positions. Expected actions describe the direct defect only. No downstream validation, cascading rejection, quarantine or deduplication runs here.

Local checks covered all nine scenarios, exact counts, disjoint selection, field preservation, replay, global random state, disabled settings, invalid rates, capacity and contract headers. The manifest remains in memory and separate from the source rows.

## 1.4.1 CSV serialization and file partitioning · 2026-12-15

Use the [staging example](../../README.md) with a clean or anomalous SourceDataset. The [contract](../contracts/csv-source-contract.md) fixes column order independently of dictionary construction. Explicit columns catch schema drift even when a first row happens to omit a field.

Stable sorting of row indices preserves duplicates and lets evaluation map each input to a file and record number without exposing private labels. Tracking indices requires memory proportional to row count. The writer quotes fields containing carriage returns or newlines and uses LF for record boundaries. Explicit null encoding keeps empty strings distinct.

### Verification and limitations

- The clean default yielded 8 files at 10,000 rows per file and 14 at 1,000. Both contained 7,623 records.
- A separate full anomaly run at 1,000 rows per file yielded 15 files and 7,683 records. Reading back the files located all 451 injected events, including duplicate copies.
- Temporary-directory tests cover byte-identical replay under separate roots, structural errors, metadata, limits, stable sorting, quoting and overwrite protection.
- A filesystem failure can leave a partial staging directory. Existing directories are refused even for identical content. Inspect incomplete work and use a fresh staging root for a manual retry. No consumer should monitor staging.

## 1.4.2 Immutable local publication · 2026-12-15

The [runnable example](../../README.md) separates staging, preparation, publication and verification. [ADR 0003](../decisions/0003-immutable-batch-publication.md) explains the local no-overwrite protocol and trade-offs.

### Recovery decisions

| Evidence | Action |
| --- | --- |
| No staging manifest | Reject publication. Use the trusted serialization result to prepare or regenerate in a fresh staging area. |
| Prepared inventory and no installed parts | Verify staging, install and verify all parts, then signal completion (`published`). |
| Matching partial delivery | Reuse matching files, install missing files and finish the manifest (`resumed`). |
| Matching complete delivery | Verify the files and return `already_published` without rewriting. |
| Different intended content or conflicting partial files | Raise PublicationConflictError. Preserve existing evidence. |
| Missing or damaged listed data | Raise FileIntegrityError. Never silently repair a completed batch. |
| Invalid or missing inventory document | Raise ManifestValidationError. |

Retries use the same prepared directory. The status and counts describe work in the current invocation. Independent verification still works after staging is removed.

### Lessons and local checks

A correct checksum can describe a structurally invalid CSV. Preparation checks headers, width, LF boundaries, batch metadata and parsed row counts as well as exact bytes. Business-level issues remain in the files for later Silver processing.

Tests interrupted installation after three of eight files, after all eight files before completion, and immediately after the control file appeared. Retries reused three, eight and eight files respectively. A damaged copy failed before installation. Tests also covered 15 anomalous parts, independent verification after removing staging, and refusal to overwrite a competing destination.

All 141 local tests passed. A separate wheel smoke test terminated a publisher process immediately after its third CSV installation. A fresh process reused those three files and installed five more. With staging moved offline, a third process verified all 7,623 records without importing generation. An abrupt exit can leave hidden temporary names. Restrict discovery to control JSON files and their listed CSVs.

## 1.4.3.1 Persistent state and identifier allocation · 2026-12-15

The [state decision](../decisions/0004-persistent-source-state.md) and [temporary example](../../README.md) describe the private API. The source state format starts at 1.0.0. A separate generator compatibility marker protects pending replay. No changes to the CSV schema or the public stateless generation API are required.

### Reading a reservation

Ranges include the start and exclude the stop. Size them from clean records. Each trial contributes genotypes per trial × replications plots and each plot contributes four observations.

| Reservation | Trials | Plots | Observations |
| --- | --- | --- | --- |
| Initial ten trials | 1–10 | 1–1,500 | 1–6,000 |
| Next two trials | 11–12 | 1,501–1,800 | 6,001–7,200 |
| Another two trials | 13–14 | 1,801–2,100 | 7,201–8,400 |

Even with 60 duplicate observations in the initial export, the second allocation begins at 6,001. The state API models these ranges without emitting incremental data. ReservationConfig owns the intended mode. GenerationConfig continues to accept initial generation only.

### Verification and limits

Temporary-directory tests exercise missing files, unsafe paths, unsupported versions, malformed state, reference corruption, pending retries, conflicts and exhausted plot capacity. Simulated interruption before replacement preserved the pending reservation. Interruption after replacement exposed the complete new revision. A separate process reopened an identical pending allocation including the UUID, timestamp and fingerprint. Fixed initial datasets matched the pre-change generator for seeds 0, 42 and 101.

The low-level advance operation cannot verify publication by itself. Step 1.4.3.3 adds a coordinator that verifies publication and supplies the matching manifest to this transition.

### Step 1.4.3.2 — Incremental generation

Call `generate_reserved_dataset(pending, references)` with the snapshot loaded from the same source. The generator trusts the store to verify its digest. The clean dataset retains reference tuples for validation. Conversion omits their rows in incremental mode. Location anomalies are unavailable in this mode.

Initial random streams keep their original seeds. Each incremental stream also uses the first reserved ID of its entity. Replaying a pending request reproduces its rows. Later allocations vary even when the seed stays fixed. Changing batch boundaries can therefore change the measurements.

| Delivery | Trial IDs | Plot IDs | Observation IDs | CSV parts at 1,000 rows | Rows |
| --- | --- | --- | --- | ---: | ---: |
| Initial | 1–10 | 1–1500 | 1–6000 | 14 | 7,623 |
| First increment | 11–12 | 1501–1800 | 6001–7200 | 4 | 1,502 |
| Second increment | 13–14 | 1801–2100 | 7201–8400 | 4 | 1,502 |

The local test verified all three manifests after moving state and staging offline. The 10,627 rows include 113 reference records delivered once. A separate 1% duplicate test exported 1,212 observations while reserving 1,200 clean IDs. The next observation remains `OBS007201`.

Broken references now use `PLT900000`. Generator compatibility marker 2 rejects pending requests saved by marker 1 because replay could change their output. Resolve any pending work with its original generator before upgrading. Both formats remained at 1.0.0 in Step 1.4.3.2.

### Step 1.4.3.3 — Publication coordination and recovery

The [runnable example](../../README.md#run-and-retry-three-local-deliveries) demonstrates six calls for three requests. The coordinator uses private state 2.0.0 and generator marker 2. The CSV contract remains 1.0.0. Read [ADR 0005](../decisions/0005-generation-coordination-and-recovery.md) before working with older state.

Six calls published three batches with 22 CSV files and 10,627 rows. Retrying the first request after both increments returned revision 1. The source remained at revision 3 with no pending work and next IDs `TRL0015`, `PLT002101` and `OBS008401`.

Recovery tests interrupted generation at ten points from reservation through state replacement. Existing published files retained their bytes and inode identities. Two additional subprocess experiments exited abruptly before publication and after publication before independent verification. Each retry used a different Python hash seed and reproduced the staged manifest bytes. Incremental duplicates increased exported rows while the counters advanced by clean counts.

A caller must keep the original request UUID. A new UUID may generate a new delivery. Completed retries depend on the original manifest and parts remaining available. The coordinator stops on missing or corrupted completed data. Only application interruption on a single-writer local filesystem has been tested.

### Step 1.4.4 — CLI and structured logging

The installed `lakehouse-lab` command supports `source init`, `source status`, `generate` and `verify`. [ADR 0006](../decisions/0006-cli-and-structured-logging.md) describes the interface and the [runbook](../runbooks/local-generation.md) covers operation and recovery.

An isolated Python 3.12 environment installed the wheel without development packages and ran outside the checkout. The initial batch contained 7,623 rows. Two increments added 1,502 and 1,514 rows. The latter included twelve duplicate observations. Retries reused the initial and anomalous batches. All three deliveries verified independently with 22 CSV files and 10,639 rows in total. Revision 3 retained next IDs `TRL0015`, `PLT002101` and `OBS008401`.

Subprocess tests also blocked the publication destination, confirmed exit 6, inspected the pending request and resumed it with the same batch UUID after restoring the destination. An altered CSV produced exit 5. These experiments used temporary local storage.

### Step 1.5.1 — Platform inventory and storage experiments

The workspace inventory confirmed a Unity Catalog metastore and compatible CPU environment metadata. The owner created the dev catalog through Catalog Explorer using default storage after the CLI creation endpoint required a metastore storage root. The metadata schema and internal managed volume were subsequently created and verified through the CLI.

Step 1.5.1.3a added a disabled-by-default source notebook and reusable storage probes. The [local experiment](../experiments/0001-databricks-filesystem-compatibility.md) passed all 40 initial probes and five read-only persistence checks from an isolated wheel. The [runbook](../runbooks/filesystem-compatibility.md) describes how to retain independent evidence and interpret failures. These results cover local temporary storage only.

Steps 1.5.1.3b–d verified the uploaded wheel and notebook, ran the serverless comparison and checked persistence in a separate execution. The driver passed all 40 initial probes. The volume passed 29 and denied hard-link creation, leaving ten dependent probes skipped. Four persistence checks passed. The fifth required a completed diagnostic publication and was skipped.

Step 1.5.1.3e.1 records the [experimental evidence](../experiments/0001-databricks-filesystem-compatibility.md) and [proposed ADR 0007](../decisions/0007-portable-generation-storage.md). Driver-local staging can reuse the existing serializer. The volume needs a different publication mechanism. Delta-backed operational state is a candidate pending validation.

### Step 1.5.2.1a — Storage interfaces

The [storage protocols](../../src/lakehouse_lab/generation/storage.py) separate source state transitions from batch publication. `SourceStateRepository` follows the existing `StateStore` signatures. `BatchPublisher.verify` takes a batch UUID and an expected SHA-256 digest so a completed request can be verified after staging disappears. It returns the manifest and its path for the existing generation result.

### Step 1.5.2.1b — Local storage adapters

`StateStore` already implements the repository protocol. [LocalBatchPublisher](../../src/lakehouse_lab/generation/local_storage.py) binds the existing publication and verification functions to one delivery root. It checks the staged inventory against the prepared manifest before publication and requires identical manifest bytes on retry. Even a whitespace change in otherwise valid JSON breaks the recorded digest.

The [local contract tests](../../tests/unit/generation/test_local_storage.py) cover reservation, publication, verification after staging goes offline, stale completion, partial deliveries and damaged evidence.

### Step 1.5.2.1c — Coordinator dependency injection

The public `execute_generation` function keeps its path arguments and supplies local storage to [coordinate_generation](../../src/lakehouse_lab/generation/coordinator.py). The coordinator checks the source before reservation and stages files locally. The publisher verifies the stored manifest bytes against the prepared digest for pending work or the recorded digest for a completed request. The coordinator advances the repository only after the verified inventory matches the prepared batch.

[Recovery tests](../../tests/integration/test_generation_recovery.py) interrupt the publisher before publication and before verification. A [CLI retry test](../../tests/integration/test_cli_recovery.py) confirms that changed manifest bytes leave the request pending and return exit code 5 even when the parsed JSON is unchanged.

### Step 1.5.2.1d — Local storage failure and recovery validation

The [storage recovery tests](../../tests/integration/test_storage_recovery.py) inject eight timeouts through the storage interfaces during an incremental request. Three simulate a lost response by running the actual write before raising the timeout. Each retry reopens local storage through `execute_generation` with the original request UUID.

| Timeout point | Increment visible on disk after timeout | First retry |
| --- | --- | --- |
| Before load or reservation | No reservation or files | `published` |
| After reservation or before publication | Pending reservation only | `resumed` |
| After publication, before verification or before state advancement | Pending reservation and complete delivery | `resumed` |
| After state advancement | Completed history and delivery | `already_completed` |

All eight cases ended at revision 2 with one completion per request, no pending work and next IDs `TRL0003`, `PLT000005` and `OBS000017`. The 11-row increment verified independently. Existing delivery files retained their bytes and inode identities. A further retry returned the same revision without changing state or delivery files.

Two more cases returned an inconsistent source identity from the verifier during pending work and during replay of an earlier completion. The coordinator rejected both results and preserved the pending increment for recovery.

Locked dependency sync, Ruff linting and formatting, and all 318 tests passed. An isolated Python 3.12 installation of the wheel reproduced the [six-call example](../../README.md#run-and-retry-three-local-deliveries) exactly. A separate CLI run published, retried and independently verified an initial delivery of 864 rows and an increment of 751 rows. These results cover one writer on local storage. Managed publication and Delta recovery remain unverified.

### Step 1.5.2.2a — Local exclusive publication experiment

[Experiment 0002](../experiments/0002-managed-publication.md) tested exclusive binary writes at final paths in disposable local directories. A separate process verified a complete delivery. Flushed prefixes remained visible and blocked retries. A manifest missing only its final newline passed the independent reader even though the stored bytes differed. Three abrupt writer exits also left incomplete files. The [runbook](../runbooks/managed-publication.md) explains how to reproduce these findings.

Locked sync, Ruff checks and all 337 tests passed locally, including 19 new tests. Seven of the 18 initial diagnostic checks exposed unsafe behavior. The tests assert that the diagnostic reports those findings accurately. The production publisher is unchanged. The local result rules out relying on exclusive creation alone for this filesystem.

### Step 1.5.2.2b — Offline notebook and wheel preparation

The [source notebook](../../notebooks/diagnostics/02_managed_publication.py) starts disabled. Probe mode runs a temporary driver baseline and a separate experiment restricted to the development catalog's internal diagnostic volume. Verify mode checks the retained volume UUID and report digest without rerunning the probes. The [runbook](../runbooks/managed-publication.md) separates artifact preparation, upload and both manual executions.

Locked sync, Ruff lint and formatting, and all 357 tests passed locally. The 20 new tests cover widget handling, sanitized errors, volume path restrictions, report identity and read-only verification. A clean Python 3.12.16 environment installed the wheel without development dependencies. All 33 Python files in the wheel matched the source tree byte for byte. Disabled mode, probe mode and verification in a fresh process ran with simulated widgets and temporary local storage. All 29 files in the simulated volume retained their bytes.

| Reviewed local artifact | SHA-256 |
| --- | --- |
| `dist/managed-publication/lakehouse_lab-0.1.0-py3-none-any.whl` | `dfd8484995c75db83a8cb1fd34ad6a2c88b61a83aef0f87bfa158e148680f738` |
| `notebooks/diagnostics/02_managed_publication.py` | `740a642b1357b46c948fd9bb99238f011ff5fa13fa1e6d9c81af1cb2ff7574db` |

No artifacts were uploaded and no managed storage was accessed in this increment.

### Steps 1.5.2.2c–f — Managed publication evidence and evaluation

- **Upload.** The exported wheel and disabled notebook from `3c35041` matched the reviewed SHA-256 values above.
- **Probe.** A one-time serverless run took 36.554 seconds. The driver passed 11 of 18 checks. The volume passed 14 of 18. Only the three visibility checks differed. The volume hid all three prefixes while open, then exposed each one after close.
- **Verification.** A separate 24.902-second execution passed PUB-12 using the retained volume UUID and report digest. Both runs finished on the first attempt. The complete diagnostic delivery persisted across executions.
- **Evaluation.** The three interrupted transfers blocked retries. The reader also accepted a manifest missing only its final newline. [Experiment 0002](../experiments/0002-managed-publication.md) records the four failures and their limits. [ADR 0007](../decisions/0007-portable-generation-storage.md) remains proposed.

Step 1.5.2.2 completed the evaluation of direct exclusive writes. The next experiment can evaluate Delta state independently. A replacement publication mechanism must still pass the recovery checks before selection.

### Step 1.5.2.3a — Local model of Delta state transitions

The [shared codec](../../src/lakehouse_lab/generation/state_codec.py) encodes and validates private state 2.0.0 and clean reference snapshots. [StateStore](../../src/lakehouse_lab/generation/state_store.py) still owns filesystem operations. The [experimental row](../../src/lakehouse_lab/diagnostics/delta_state.py) stores both documents as UTF-8 strings. Its `state_sha256` column covers the exact stored state bytes, including the embedded checksum. The embedded checksum covers the canonical document with that checksum field omitted.

For this two-step lifecycle, the transition version equals twice the completed revision plus one when a reservation is pending. It counts logical changes to one source, independently of Delta table history. An identical pending retry returns the same row, including its UTC timestamp. The caller must reload after a stale version or an uncertain write. Completed replays still require the coordinator to verify the original delivery.

The [compatibility test](../../tests/integration/test_delta_state_model.py) compares every state against the local store and SHA-256 values captured before extraction at `824268e`. The 1,470-byte reference snapshot stayed identical throughout. The initial delivery contained 28 records and the increment contained 11.

| Event | Transition version | Revision | Pending | State JSON bytes |
| --- | ---: | ---: | --- | ---: |
| Initialize | 0 | 0 | None | 381 |
| Reserve initial | 1 | 0 | A | 1,342 |
| Complete initial | 2 | 1 | None | 891 |
| Reserve increment | 3 | 1 | B | 1,857 |
| Complete increment | 4 | 2 | None | 1,374 |

Both completed retries preserved local state. The next IDs were `TRL0003`, `PLT000005` and `OBS000017`. Locked sync, Ruff lint and formatting, and all 389 tests passed, including 32 new cases. The tests cover missing or duplicate rows, conflicting reservations, mismatched inventories, stale versions and corrupt documents.

These measurements describe JSON payloads only. Python guards validate the supplied snapshot. A later Delta write must enforce its own source, version and pending identity predicates and verify the result after reloading. Table creation, transaction behavior, cross-execution recovery and resource use remain untested.

### Step 1.5.2.3b — Offline SQL and notebook checks

The [SQL adapter](../../src/lakehouse_lab/diagnostics/delta_sql.py) targets one UUID-named development table per experiment. The [notebook](../../notebooks/diagnostics/03_delta_state.py) starts disabled. The [runbook](../runbooks/delta-state.md) describes the approval boundaries, SQL limits and checks DS-01 through DS-15.

In the [offline tests](../../tests/integration/test_delta_experiment.py), the probe left request B pending at transition version 3 and revision 1. Recovery validated the original checkpoint, verified the temporary 11-record increment and advanced to version 4 and revision 2. A repeat recovery used only reads. An injected timeout before the update left B pending. A timeout after the update was resolved by reading the committed row. Neither case reissued the update automatically.

Locked sync, Ruff lint and formatting, and all 420 tests passed, including 31 new cases. The tests used SQLite and simulated the notebook environment. The production generator is unchanged. No wheel was built or uploaded for this step. No Databricks table was created. Spark SQL compatibility, managed recovery and resource consumption remain unverified.

### Step 1.5.2.3c — Local Delta artifacts

Two local builds from `a11d443` with uv 0.13.15 produced identical wheels. All 37 packaged Python files matched the committed source and the installed files byte for byte. All 42 wheel inventory entries passed verification. A clean Python 3.12.16 environment contained only `lakehouse-lab` 0.1.0. The [runbook](../runbooks/delta-state.md#reproduce-the-local-artifacts) gives the build and import checks.

| Reviewed local artifact | SHA-256 |
| --- | --- |
| `dist/delta-state/lakehouse_lab-0.1.0-py3-none-any.whl` | `3f3246cf27fa921b2b46144ac3b9a4529e5676a9b92ed5e168b60b434e25ae4d` |
| `notebooks/diagnostics/03_delta_state.py` | `4a2576610937430e78f358f87f853849eb175f3127b7cc362dfc9ead8f12b147` |

Each notebook invocation used a fresh process, simulated widgets and a temporary SQLite database. The counts below cover notebook SQL calls only.

| Invocation | Calls | Observed result |
| --- | ---: | --- |
| Disabled | 0 | No package import or database creation |
| Probe | 14 | Version 3, revision 1, B pending |
| Incorrect checkpoint | 1 | Rejected after one read, database bytes unchanged |
| Recovery | 4 | One update to version 4, revision 2, no pending request |
| Repeat recovery | 2 | Reads only, database bytes unchanged |

Both completions retained the expected counts of 28 and 11 records. Locked sync, Ruff checks and all 420 tests passed. No artifacts were uploaded and no managed compute or storage was accessed.

### Step 1.5.2.3d — Workspace artifact verification

Uploaded the reviewed artifacts to a new folder in the user's workspace home with overwrite disabled. The workspace identified the wheel as a file and the notebook as a Python notebook. The first wheel export rejected `RAW`. Exporting the same file with `AUTO` succeeded. The exported wheel (57,467 bytes) and notebook source (2,345 bytes) matched the local bytes and both SHA-256 values recorded in Step 1.5.2.3c.

The notebook remained disabled. This step created no table, submitted no run and configured no job or schedule.

### Step 1.5.2.3e — First serverless Delta probe

Both remote hashes matched the reviewed artifacts before submission. One serverless notebook task in environment 6 completed on its first attempt in 63.832 seconds. The task passed DS-01 through DS-10 and DS-15. Unity Catalog metadata confirmed a managed Delta table with the expected ten column names, types and nullability.

The probe verified the 28-record initial batch in temporary driver storage and completed A. Reissuing the stale version-zero update left the version-two row intact. The probe then reserved B and reloaded transition version 3, revision 1. The state and reference documents contained 1,887 and 1,485 UTF-8 bytes respectively. A separate local reconstruction matched the saved state digest and SQL operation sequence. The original checkpoint is retained privately for recovery.

| SQL operation | Calls | Total client time (s) |
| --- | ---: | ---: |
| CREATE | 1 | 12.906 |
| INSERT | 1 | 5.098 |
| UPDATE | 4 | 13.399 |
| SELECT | 8 | 8.529 |
| Total | 14 | 39.932 |

All 14 calls returned. The probe disregarded update acknowledgements and checked the stored results by reading them back. No actual timeout occurred. The stale update was sequential. The CLI did not report a remaining Free Edition compute balance. The timings measure elapsed time only.

### Step 1.5.2.3f — Serverless recovery and evaluation

A separate one-time run passed DS-11 through DS-15 on its first attempt in 26.034 seconds. The original checkpoint matched. Three reads and one conditional update took 5.992 seconds in total. Recovery completed B at version 4, revision 2, with no pending request. The first local export parser searched for DS-10, which belongs to the probe. Re-reading the same task export with DS-11 recovered the summary without another execution.

The final digest matched a local reconstruction with one completion per request. It retained A's 28 records and B's 11 records. Next IDs were `TRL0003`, `PLT000005` and `OBS000017`. A local replay used only two reads. Locked sync, Ruff checks and all 420 tests passed.

[Experiment 0003](../experiments/0003-delta-state.md) supports keeping Delta as a single-writer state candidate. The managed publisher still needs a separate evaluation. No cleanup ran.

### Publication follow-up — Offline Files API experiment

[Experiment 0004](../experiments/0004-files-api-publication.md) simulated create-only uploads, lost responses and three interruption points. The receiver that discarded incomplete requests passed all 11 checks. The other two receivers each passed eight and failed the three retry checks. An independently retained digest detected a missing final newline even when the simulated request succeeded and the JSON reader accepted the inventory.

Locked sync, Ruff lint and formatting, and all 452 tests passed, including 32 new cases. The tests require the diagnostic to report unsafe receiver behavior accurately. The production publisher, delivery contract and Databricks workspace are unchanged.

### Publication follow-up — Serverless directory check prepared locally

The local OAuth session reached the existing internal volume through v3 and v2 directory metadata requests. The v3 check returned HTTP 200 without a redirect. The [disabled notebook](../../notebooks/diagnostics/04_files_api_access.py) tests the separate serverless authentication path. The [runbook](../runbooks/files-api-access.md) describes the fixed destination, scope and failure stages.

Locked sync, Ruff lint and formatting, and all 497 tests passed, including 45 new cases. All 39 Python files in the local wheel matched their sources and all 44 wheel inventory entries were verified. A separate isolated check used the installed wheel and Databricks SDK 0.122.0 with simulated runtime credentials, token exchange, metastore calls and HTTPS. The package has no new runtime dependencies.

| Reviewed local artifact | SHA-256 |
| --- | --- |
| `dist/files-api-access/lakehouse_lab-0.1.0-py3-none-any.whl` | `09a0f237d318b64ca07a4766785035a7563c7ca9cf514fddc7bdab30d5c32f6b` |
| `notebooks/diagnostics/04_files_api_access.py` | `43b0e0e1827484501f98ec49247ec38474d6cf6218941ac9a5110505c5372d2f` |

No artifact was uploaded and no managed task ran in this increment. Serverless OAuth, network routing, cost and actual interruption behavior remain unverified.

### Publication follow-up — Directory check artifacts verified in the workspace

The wheel and disabled Python notebook from `96aefcc` were imported into a fresh workspace folder with overwrite disabled. The exported wheel (62,229 bytes) and notebook source (3,367 bytes) matched the reviewed bytes and SHA-256 values above. All 39 Python files in the wheel matched the committed sources.

This upload step used workspace storage only. No notebook ran, no volume files were accessed and no workspace settings changed.

### Publication follow-up — Serverless directory access verified

After separate approval, both exported artifacts matched the reviewed hashes again. One serverless environment 6 task ran with `mode=probe`, a 300-second timeout and zero retries. It succeeded on the first attempt in 23.608 seconds. The notebook still defaults to `disabled`.

The [directory check](../runbooks/files-api-access.md) verified the workspace and metastore, established TLS and requested the `files` scope through runtime OAuth. The regional directory `HEAD` returned HTTP 200 without a redirect. The notebook measured 513 ms for TLS, OAuth and the request combined. The task export included the source's disabled return value. Filtering for the HTTP status and duration identified one result at stage `head` with status `passed`. No rerun was needed.

The diagnostic accessed directory metadata only. It created no saved job or schedule and changed no settings. The network route, remaining compute quota and cost of transferring file contents were not measured. Upload permissions and interrupted writes remain untested.

### Phase A — Local conditional upload diagnostic

The [new notebook](../../notebooks/diagnostics/05_files_api_upload.py) starts disabled. The [upload check](../../src/lakehouse_lab/diagnostics/files_api_upload.py) uses one synthetic crop CSV from the existing fixture. Simulated storage accepted the first create-only request and rejected both the duplicate and the different payload. Three independent HTTP responses returned the original 138 bytes. The [runbook](../runbooks/files-api-upload.md) specifies the target, budget, expected evidence and stop conditions.

Notebook 04 retains its single directory check. Both notebooks now use the same runtime OAuth and workspace validation code. The previous managed run used the earlier artifacts. No Phase A artifact was uploaded and no managed task ran.

Locked sync, Ruff lint and formatting and all 547 tests passed, including 50 new cases. All 41 packaged Python files matched their sources and all 46 wheel inventory entries were checked. The 95 focused tests also passed against a temporary installation of the wheel. A separate offline check exercised Python's HTTP request encoding and response parsing with simulated sockets.

| Local artifact | SHA-256 |
| --- | --- |
| `dist/files-api-upload/lakehouse_lab-0.1.0-py3-none-any.whl` | `ef7f77b12a4cab5899e8cc909c54834b84a66eb6dba5cd020c8749bdfaa999b6` |
| `notebooks/diagnostics/05_files_api_upload.py` | `11779623771e87273133bca2324dbeac4e373664aba4a1e659c4400cb037c0a6` |
| `notebooks/diagnostics/04_files_api_access.py` | `7744979a4d4b8dd95dd238d90fdec4e3d1a912d09bee27e4955072ed1396316b` |

### Phase B — Workspace artifacts verified

The development profile owned the catalog, schema and internal managed volume. The isolated catalog had a read-write binding for this workspace. Files API v3 was enabled. These checks establish the expected privileges. They do not demonstrate a successful conditional write.

The wheel and disabled notebook 05 from `73ffc40` were imported into a fresh workspace folder with overwrite disabled. The folder contained exactly those two objects. The exported wheel (65,258 bytes) and Python source (1,925 bytes) matched the original files byte for byte and matched the Phase A SHA-256 values above. No task ran, no volume file was written and no settings changed.

### Phase B — Conditional creation denied

The owner reconfirmed personal Free Edition. The storage metadata placed the volume under the catalog path in the same bucket as the workspace catalog. The network route and remaining quota were unavailable. Before execution both artifact exports matched the reviewed hashes again.

One serverless environment 6 submission requested one task, a 300-second timeout, `max_retries=0` and `retry_on_timeout=false`. The run failed after 51.062 seconds. Databricks returned two attempts for the same task key. Each started the notebook with a different synthetic UUID. No second submission was made.

| Attempt | Notebook duration | First conditional PUT | Verified reads | Subsequent file metadata check |
| --- | ---: | --- | ---: | --- |
| 0 | 253 ms | HTTP 403 | 0 | File not found |
| 1 | 299 ms | HTTP 403 | 0 | File not found |

Each exported result stopped at `create`. Neither attempted a GET, duplicate PUT or conflicting PUT. Follow-up Files API v2 HEAD requests from the local profile found the parent directory and neither exact filename. No cleanup ran. A 403 alone cannot identify the denying policy. The [runbook](../runbooks/files-api-upload.md) records the separate serverless retry control and the limits of the evidence.

### Phase B.1 — Local upload safeguards

The two submissions for directory access and conditional creation had the same creator. Only the original run appeared in the upload repair history. The existing records did not establish the runtime identity, denial reason or cause of the second attempt.

The [one-time request builder](../../src/lakehouse_lab/diagnostics/files_api_submission.py) disables retries and serverless auto-optimization. The [updated notebook](../../notebooks/diagnostics/05_files_api_upload.py) accepts only the first execution of an unrepaired job and checks the active runtime user against the owner of the internal managed volume. Unexpected HTTP errors produce a predefined category or `unclassified`. The [runbook](../runbooks/files-api-upload.md#local-safeguards) explains the checks and their limits.

In an offline replay of the denial, the first attempt sent one conditional PUT and the second stopped before SDK initialization. A loopback server received the exact request from Databricks CLI 1.31.0 using synthetic credentials. The locked sync, Ruff checks and all 599 tests passed, including 52 new cases. All 147 focused tests passed against the installed wheel. All 42 Python sources and 47 wheel inventory entries were verified.

| Local artifact | SHA-256 |
| --- | --- |
| `dist/files-api-guarded-upload/lakehouse_lab-0.1.0-py3-none-any.whl` | `9ea9dd4581445fdd00f56efe079beb5c7c31f1935f54146922ec194882accdfd` |
| `notebooks/diagnostics/05_files_api_upload.py` | `c4985c4a6af0a416ca350e33d7c239954b26ebd69ba1b209a1648f841bb46fdb` |
| `notebooks/diagnostics/04_files_api_access.py` | `7744979a4d4b8dd95dd238d90fdec4e3d1a912d09bee27e4955072ed1396316b` |

Phase B.1 ended before artifact upload. The original HTTP 403 remained unresolved.

### Phase B.2 — Guarded v3 execution

The wheel and disabled notebook 05 from `d7558cd` were imported into a fresh workspace directory with overwrite disabled. Both exports matched the Phase B.1 SHA-256 values and original bytes again before submission. The personal Free Edition workspace used its managed storage. Remaining quota and the actual network route were unavailable.

The one-time serverless submission requested environment 6, 300-second limits, zero retries and disabled auto-optimization. Databricks recorded one attempt, zero repairs and a failed run lasting 24.928 seconds. The notebook accepted the execution counters and confirmed that the active runtime user owned the managed volume. The first conditional PUT returned HTTP 403 at `create` with category `permission_denied`. The helper measured 233 ms and verified zero reads. There was no duplicate or conflicting PUT. A single attempt cannot establish why the previous run had two.

### Phase B.3 — Read-only investigation

The local profile's Files API v2 HEAD requests found the parent directory and returned file not found for the exact synthetic target. No cleanup ran. The same profile owned the catalog, schema and volume. The catalog had a read-write binding for this workspace and Files API v3 was enabled. The effective-grants lookup returned no separate user grants. [Ownership](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges) already confers privileges on each owned object.

The requested [`files` scope](https://docs.databricks.com/api/workspace/scopes) covers uploads and metadata. The owner check uses the runtime SDK before the separate OAuth exchange. The effective rights of the exchanged token and the specific denying policy remain unknown. The [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) do not identify a blanket upload prohibition. No grants, scopes or workspace settings changed.

### Phase B.4 — Local v2 diagnostic

The [guarded v2 mode](../runbooks/files-api-upload.md#what-the-check-does) uses the runtime workspace origin and sends `overwrite=false` on every PUT. Its submission requires a dedicated v2 artifact folder. The notebook keeps the same owner, counter, timeout and OAuth checks. There is no automatic fallback between API versions.

Simulated storage accepted the first PUT, rejected the duplicate and conflicting payloads, and returned the original 138 bytes on all three reads. An ambiguous HTTP 409 stopped the sequence. A replay after a simulated 403 stopped before a second write. A separate simulated socket check verified the six encoded HTTP requests and response handling.

Locked sync, Ruff lint and formatting and all 667 tests passed. The 215 focused tests passed against a temporary wheel installation. All 42 packaged Python sources and 47 wheel inventory entries were verified.

| Local artifact | SHA-256 |
| --- | --- |
| `dist/files-api-v2-guarded-upload/lakehouse_lab-0.1.0-py3-none-any.whl` | `79acfebef7f9fe5ca8152ae1137212e6991cc5a0639220880ccd47acf360a062` |
| `notebooks/diagnostics/05_files_api_upload.py` | `27a5e448555c992fcd0524c730d289031648846c13a7079180ee07083253e174` |
| `notebooks/diagnostics/04_files_api_access.py` | `7744979a4d4b8dd95dd238d90fdec4e3d1a912d09bee27e4955072ed1396316b` |

Phase B.4 ended with local verification. The first managed v2 upload followed in Phase B.6.

### Phase B.5 — Workspace verification

The active profile owned the development catalog, schema and internal managed volume. The workspace had a read-write binding. A v2 directory HEAD succeeded. The wheel (67,857 bytes) and disabled notebook 05 (2,682 bytes) from `bbc7964` were imported into a fresh workspace folder with overwrite disabled. The folder contained exactly those two objects. Both exports matched the original bytes and Phase B.4 hashes, including a second comparison immediately before submission.

### Phase B.6 — Guarded v2 execution

One [guarded v2 task](../runbooks/files-api-upload.md) succeeded in the personal Free Edition workspace. The submission requested serverless environment 6, 300-second task and run limits, zero retries and disabled auto-optimization. Databricks recorded only attempt 0 and no repairs. The run took 22.855 seconds. The upload helper measured 1.748 seconds. The active runtime user matched the managed volume owner.

All three PUTs addressed one synthetic crop CSV with `overwrite=false`. Each GET used a fresh connection from the same driver and checked the size and SHA-256 against the original inventory.

| PUT | HTTP result | Following GET | Verified content |
| --- | --- | --- | --- |
| Original CSV | 204 | 200 | Original 138 bytes |
| Identical CSV at the same path | 409 | 200 | Original 138 bytes |
| Different crop ID, same length | 409 | 200 | Original 138 bytes |

Both 409 responses passed the helper's already-exists check. The printed result reported `api_version=v2`, `status=passed`, `stage=verify_conflict`, `verified_reads=3` and `error_category=null`. The diagnostic left one synthetic CSV in the internal volume. It published no delivery manifest. Run references and the synthetic filename remain private.

This establishes preservation after completed create-only requests in this run. The network route and remaining quota were unavailable. The v3 HTTP 403 remains unexplained. A separate reader, interrupted requests, lost acknowledgements and recovery after restart still need evaluation before selecting a publisher.

### Phase C — Local v2 recovery

[Experiment 0005](../experiments/0005-files-api-v2-recovery.md) exercised 17 local probes using temporary synthetic deliveries. The writer regenerated the eight CSVs and manifest from fixed inputs after staging was removed. Separate reader processes checked the trusted manifest digest and inventory at 37 checkpoints.

- Three interrupted transfers recovered when the receiver discarded incomplete bytes. Six probes reported the expected failure when a retained prefix occupied the immutable target. Recovery left those files unchanged.
- Both lost acknowledgements were reconciled without rewriting the target. All five successful cases replayed with zero additional PUTs.
- Six negative controls confirmed that bad sources, damaged contents, uncertain conflicts and read failures withheld delivery. Removing only the manifest newline preserved valid JSON. The trusted digest caught the missing byte.

Locked sync, Ruff lint and formatting, 70 focused tests and all 705 tests passed, including 38 new tests. The expected six diagnostic failures describe unsafe simulated storage behavior. No Databricks resources were used. [ADR 0007](../decisions/0007-portable-generation-storage.md) remains proposed pending managed evidence.

### Phase D — Managed recovery proposal

[Experiment 0006](../experiments/0006-managed-files-api-v2-recovery.md) proposes testing one interrupted CSV before the two manifest interruptions and two lost acknowledgements. Each group separates fault injection, recovery and independent verification across three manual runs. A visible prefix or blocked recovery would stop the experiment. Missing observations leave the result inconclusive.

The network route and quota remain unverified. Each managed action requires separate approval and confirmation of zero additional cost.

### Phase D.1 — Local recovery diagnostic

The [runbook](../runbooks/files-api-v2-recovery.md) describes the private plan, the disabled notebook and the three roles. The offline simulation exercised all six submissions across five case roots. A temporary volume received 45 directory PUTs and 48 file PUTs, including three interrupted requests. Five independent Python processes accepted the completed batches. Recovery preserved every existing file. Exposed or retained prefixes stopped the affected group and blocked recovery. The manifest missing only its final newline was rejected before the reader followed any CSV path.

The first fresh-process check rejected a valid batch because the Phase C launcher passed its fixed batch ID. The launcher now accepts the case ID and retains the original default for Phase C. Locked sync, Ruff lint, formatting, 193 focused checks and all 762 tests passed, including 57 new tests.

| Local artifact | Bytes | SHA-256 |
| --- | ---: | --- |
| `lakehouse_lab-0.1.0-py3-none-any.whl` | 81,914 | `55c09ad47864fa6fb4cc84d32358752d3a33535817d8081c2173ca14cd1a38b1` |
| `06_files_api_v2_recovery.py` | 1,801 | `74e77a22e23ae723f67783d5bcd52d160b6a15c981ab562612be2bb8d1cd49f6` |

All 46 Python files in the built wheel matched local sources. The packaged builder constructed the six requests offline using synthetic inputs. No workspace access, artifact upload or job execution occurred. [ADR 0007](../decisions/0007-portable-generation-storage.md) remains proposed.

### Phase D.2 — Workspace artifacts verified

The active CLI identity owned the development catalog, schema and managed volume. The workspace, catalog, schema and volume matched the AWS metastore. The isolated catalog had a read-write binding for the workspace. Files API v2 accepted a directory metadata request. The profile saw zero active job runs, and the owner confirmed the workspace still showed Free Edition without a visible quota warning.

The reviewed wheel and disabled Notebook 06 from `f29618b` were imported into a fresh workspace folder with overwrite disabled. The folder contained exactly two objects. The exported wheel (81,914 bytes) and Python notebook (1,801 bytes) matched the local artifacts byte for byte and matched the retained SHA-256 digests. No Phase D job was submitted.

### Phase D.3 — Revised preflight

The revised preflight uses the Free Edition terms as the cost basis for Files API v2 on the existing personal workspace and managed volume. The actual route and remaining compute quota are still unknown. The first pilot submission requires separate execution approval. It checks compute availability and stops on any quota rejection, charge notice or other failure. [Preflight details](../runbooks/files-api-v2-recovery.md#d3-preflight)

### Phase D.3 — First injection inconclusive

Databricks admitted one serverless task. The run took 30.705 seconds and recorded attempt 0 with no repairs. The diagnostic took 6.540 seconds. It created nine parent directories, created and verified seven synthetic CSVs, and attempted the eighth PUT with a 111-byte prefix of a 222-byte body. The observer received HTTP 404 while the upload was paused. The notebook reported `inconclusive` with category `unclassified` before recording a checkpoint.

A read-only check after disconnect returned HTTP 200 for metadata on each of the seven earlier CSVs and both target parents. The interrupted CSV and manifest both returned HTTP 404 with JSON error code `NOT_FOUND`. This confirms the observed post-disconnect state. The paused checkpoint remains inconclusive and recovery was deferred.

The local fix recognizes `NOT_FOUND` alongside `RESOURCE_DOES_NOT_EXIST`. A missing-file result still depends on HTTP 404, verified bytes at a known-good path and a successful parent-directory metadata request. The new offline coverage reproduced the inconclusive result before the fix, then passed the full simulated matrix with both response codes. Negative cases cover an unverified control file, a missing parent and a contradictory HTTP status. [Databricks API error codes](https://docs.databricks.com/api/workspace/errors)

| Corrected local artifact | Bytes | SHA-256 |
| --- | ---: | --- |
| `lakehouse_lab-0.1.0-py3-none-any.whl` | 81,923 | `a7e008ed6563e8bf2911a0ab18ea233c6a0d362fd749287a560adca85d420f87` |
| `06_files_api_v2_recovery.py` | 1,801 | `74e77a22e23ae723f67783d5bcd52d160b6a15c981ab562612be2bb8d1cd49f6` |

### Phase D.3 — CSV pilot passed

The corrected artifacts from `d952194` were uploaded to a fresh workspace folder with overwrite disabled. Both exports matched the local bytes and digests. A new pinned plan supplied the same batch inventory and trusted manifest digest to three separately submitted serverless runs. All three reported success on attempt 0 with no repairs. The notebook output was verified separately from the exported source.

| Role | Run time | Diagnostic time | Directory PUTs | File PUT attempts | File and listing GETs | Directory HEADs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Injection | 33.148 s | 9.280 s | 9 | 8 | 22 | 4 |
| Recovery | 28.405 s | 6.371 s | 0 | 2 | 31 | 3 |
| Read-only verification | 26.321 s | 2.262 s | 0 | 0 | 9 | 0 |

- The injection interrupted the last CSV after 111 of 222 bytes. At both the paused and closed checkpoints, the observer verified the directory access and found the interrupted CSV and completion marker absent. The reader withheld the batch at both checkpoints. The seven earlier CSVs matched the expected bytes.
- The recovery run started from the same incomplete state. It verified the existing CSVs, created the eighth CSV, and wrote the completion manifest last. Its replay check accepted the completed batch and planned zero further writes.
- The separate verification run returned HTTP 200 for the marker and all eight CSVs, matched the trusted digest, and accepted the completed batch with zero writes.

The first inconclusive injection and the successful pilot used four of the seven approved submissions. The pilot establishes sampled visibility and single-writer CSV recovery for this case. Continuous visibility between checkpoints and the actual network route remain unverified. [Recovery runbook](../runbooks/files-api-v2-recovery.md#d3-pilot-result)

### Phase D.4 — Follow-up cases passed

The three follow-up submissions used the same pinned plan and corrected artifacts as the successful pilot. The wheel and notebook exports matched their reviewed bytes before each submission. Each role ran once on attempt 0 with no repairs. The exported notebook results matched the expected counts and checkpoints.

| Role | Run time | Diagnostic time | Directory PUTs | File PUT attempts | File and listing GETs | Directory HEADs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Injection | 58.351 s | 35.362 s | 36 | 35 | 112 | 5 |
| Recovery | 45.254 s | 20.617 s | 0 | 3 | 108 | 6 |
| Read-only verification | 31.699 s | 7.445 s | 0 | 0 | 36 | 0 |

| Case | Observed at injection | Recovery |
| --- | --- | --- |
| Manifest interrupted halfway | Marker absent during the pause and after disconnect. The reader withheld the batch. | Verified the eight CSVs and wrote the missing manifest. |
| Manifest interrupted before the final LF | Marker absent during the pause and after disconnect. The reader withheld the batch. | Verified the eight CSVs and wrote the missing manifest. |
| CSV acknowledgement withheld | CSV matched the pinned bytes. The reader withheld the batch while the marker was absent. | Reused the CSV and wrote the missing manifest. |
| Manifest acknowledgement withheld | Marker matched the pinned digest and the reader accepted the batch. | Verified the existing batch with zero writes. |

All four replay checks accepted their batches with zero planned writes. The independent verification run accepted all four manifests and all 32 CSVs with 36 GETs and zero writes.

Phase D used seven submissions including the first inconclusive attempt. The six successful runs validated five batches at the original paths. The experiment used 54 directory PUTs and 56 file PUT attempts including the first injection. The results support review of the managed publisher and Delta state design in Step 1.5.2.4. [Experiment 0006](../experiments/0006-managed-files-api-v2-recovery.md#managed-results)

### Step 1.5.2.4 — Managed storage design accepted

The approved single-writer design uses Files API v2 create-only writes for immutable batches and one managed Delta table for source reservations and progress. The publication and state experiments passed separately. Step 1.5.2.7 must demonstrate that a new execution can verify a durable batch published before its Delta commit, preserve the files and complete the original reservation exactly once. The accepted decision covers the personal Free Edition lab. [ADR 0007](../decisions/0007-portable-generation-storage.md) · [Architecture](../architecture/overview.md#databricks-storage-architecture)

### Remaining work

| Step | Scope | Evidence required |
| --- | --- | --- |
| 1.5.2.5–6 | Implement the selected publisher and state repository | Shared contract tests and injected failure cases |
| 1.5.2.7 | Validate integration | Independent verification and recovery across serverless runs |
| 1.5.3 | Configure and deploy the manual generator job | Validated development bundle and deployed settings |
| 1.5.4 | Run an initial delivery | Verified small synthetic batch |
| 1.5.5 | Exercise incremental delivery and recovery | Stable identifiers, manifests and counters across retries |

Implementation, provisioning, deployment and execution remain separately approved steps. Managed publication evidence covers isolated synthetic diagnostics.
