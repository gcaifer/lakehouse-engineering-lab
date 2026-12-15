# Milestone 1 — Synthetic agricultural data generation

## 1.1 Domain and source contracts · 2026-12-15

The [eight-entity model](../architecture/agricultural-data-model.md) and [CSV contract v1.0.0](../contracts/csv-source-contract.md) specify a fictional field trial source. This step covers documentation only. No generator, datasets, ingestion code or workspace resources were created.

### Design choices

Separate crop and season records add two joins compared with embedding labels on trials. They let us test broken references and vary the season calendar independently. A long observation table lets a new trait reuse the same measurement columns. Consumers must join the trait dictionary to interpret units. Four measurements on one plot count as four observation rows and one experimental unit.

A primary key detects a repeated source ID. A second ID with the same plot, trait and day still violates the measurement grain. Later tests should cover both cases independently. Completion manifests handle multi-file readiness, while record validation handles agricultural quality.

### Initial generation specification

The table covers the full milestone. GenerationConfig currently accepts the initial generation fields through replications. The four traits are fixed. File splitting and anomaly controls are deferred.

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
| quality_enabled | false | Boolean, false disables every anomaly rate |

For each trial choose distinct genotypes of the matching crop. Place each once per replication, with distinct plot numbers. Generate one observation per specified trait per plot. The default clean batch contains 2 crops, 2 seasons, 5 locations, 100 genotypes, 10 trials, 1,500 plots, 4 traits and 6,000 observations. That totals **7,623 data rows**, excluding headers.

For reproducibility, fix all inputs, source state, generator and Python versions. Compare CSV bytes across separate empty roots. A seed alone cannot fix timestamps or UUIDs. For incremental batches, persist identifier allocation and reuse parent IDs. Reject incremental mode until that state is available. State storage and recovery remain future design work.

### Planned anomaly controls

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

#
## 1.2 Deterministic generation · 2026-12-15

Call `generate_dataset(GenerationConfig(...))` from `lakehouse_lab.generation`. See the [runnable example](../../README.md). Validation rejects unsupported modes and invalid settings before generation. Each call returns a frozen dataset containing tuples of frozen records. Metadata lives on the dataset and will be appended to individual rows during serialization.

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

### Remaining work

1. **1.3** Add anomaly controls and verify ground truth in isolation.
2. **1.4** Test CSV round trips, incremental identity, publication failures and immutable retries.
3. **1.5** Verify managed storage and a bounded manual generator job after separate approval.

Each step requires approval. Workspace execution and cloud publication semantics remain untested.
