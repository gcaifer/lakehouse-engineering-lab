# Field trial CSV contract v1.0.0

This is a specification for the generator and its planned independent consumer. The [relational dictionary](../architecture/agricultural-data-model.md) defines the logical fields, units, keys and clean-data constraints. The [milestone plan](../milestones/01-synthetic-data-generation.md) defines generation parameters.

## Record encoding

Use UTF-8 without BOM, a comma delimiter, LF after every record including the last, and exactly one header per file. Use minimal double quoting for fields containing commas, quotes or line breaks. Double embedded quotes. Preserve spaces. Count parsed records, excluding the header. No compression.

Reserve the two characters `\N` for null, even when quoted. Forbid that literal as ordinary text. An empty string stays empty and fails required text validation. All fields are required in clean deliveries. Use valid Gregorian dates as YYYY-MM-DD, base-ten integers without grouping, and decimal(12,2) with a period and exactly two fractional digits. No exponent notation. Retain the source spelling of invalid values for later validation.

## Shared delivery fields

Append these non-null fields in order to every entity. All records in one batch share these values.

| Column | Logical type | Meaning |
| --- | --- | --- |
| `source_system` | string | Stable source namespace, default `synthetic_field_trials` |
| `batch_id` | UUID | Unique delivery, lowercase canonical hyphenated form |
| `generated_at` | UTC timestamp | Batch creation time at second precision, e.g. `2026-12-15T12:00:00Z` |

An entity ID survives a subsequent delivery. A new batch ID alone never makes an existing observation a new measurement. Ingestion run IDs, file paths and anomaly labels are outside this source schema.

### In-memory representation

`to_source_records` supplies the following columns in order, including metadata. A missing field value is Python `None` until the staging writer encodes it as `\N`. Malformed test values remain literal text. Neither anomaly labels nor row indices belong in CSV. This clarification leaves contract v1.0.0 unchanged.

## Exact headers

Each block gives the first line of every part for that entity. Reject missing, extra or reordered columns at the file boundary and retain the original file for investigation.

### crops

```csv
crop_id,crop_name,source_system,batch_id,generated_at
```

### seasons

```csv
season_id,season_name,start_date,end_date,source_system,batch_id,generated_at
```

### locations

```csv
location_id,location_name,region,source_system,batch_id,generated_at
```

### genotypes

```csv
genotype_id,crop_id,genotype_name,source_system,batch_id,generated_at
```

### trials

```csv
trial_id,crop_id,season_id,location_id,planting_date,harvest_date,source_system,batch_id,generated_at
```

### plots

```csv
plot_id,trial_id,genotype_id,replication,plot_number,source_system,batch_id,generated_at
```

### traits

```csv
trait_id,trait_name,measurement_unit,source_system,batch_id,generated_at
```

### observations

```csv
observation_id,plot_id,trait_id,observation_date,observed_value,source_system,batch_id,generated_at
```

## Reading an observation

Illustrative rows assume the referenced plots exist and the dates are within their trials. The first height is clean. The second value cannot be parsed as a decimal. The third is missing. Both invalid rows should remain traceable for quarantine.

```csv
observation_id,plot_id,trait_id,observation_date,observed_value,source_system,batch_id,generated_at
OBS000001,PLT000001,TRT003,2026-02-10,95.00,synthetic_field_trials,550e8400-e29b-41d4-a716-446655440000,2026-12-15T12:00:00Z
OBS000002,PLT000002,TRT003,2026-02-10,abc,synthetic_field_trials,550e8400-e29b-41d4-a716-446655440000,2026-12-15T12:00:00Z
OBS000003,PLT000003,TRT003,2026-02-10,\N,synthetic_field_trials,550e8400-e29b-41d4-a716-446655440000,2026-12-15T12:00:00Z
```

## Local staging in 1.4.1

The serializer checks each batch for the exact set of nonempty entity collections required by its mode, exact column sets, compatible source values and consistent delivery metadata before creating a batch directory. Input dictionary order is immaterial. File headers follow the exact sequences above. Malformed business values remain intact for downstream validation.

Sort primary keys as text, with null keys first and stable ties. Split on parsed data records, excluding headers. A positive integer limit defaults to 10,000. Reject more than 9,999 parts per entity. Staged files follow the published naming pattern below under `staging/`.

Each returned file descriptor has an entity, path, record count and in-memory `source_indices`. Entry zero identifies the serializer input index for the first data record in that file. For evaluation, match the entity and the injector's zero-based output index. Embedded newlines mean logical record numbers can differ from physical line numbers. These coordinates never enter the CSV.

## Delivery and completion

The local producer and reader support both modes. An initial manifest covers all eight entities. An incremental manifest covers exactly `trials`, `plots` and `observations`. Each required entity must contribute at least one record across its parts. Verification checks delivery integrity. Resolving references to earlier deliveries requires source history.

Use a configurable root under ignored `data/` locally. The future managed volume will supply its own root. Paths below are relative to that root.

```text
staging/<batch_id>/manifest.json
staging/<batch_id>/<entity>/
published/<batch_id>/<entity>/<entity>_<timestamp>_<batch_id>_<sequence>.csv
control/<batch_id>.json
```

Use the lower-case entity names above. Derive the compact UTC timestamp from generated_at, for example `20261215T120000Z`. Start the four-digit part sequence at `0001` independently for each entity. Sort records by primary key before splitting, preserving relative order for duplicate IDs.

1. Stage all parts. An initial delivery must include all eight entities. Incremental deliveries omit the five unchanged reference entities and reference previously delivered parents. Validate headers, part sequences and record counts before publication.
2. Publish complete parts without overwriting existing paths. Keep staging outside discovery. Validate platform-specific copy completion before relying on a move. If a part fails, withhold the completion manifest.
3. Publish one UTF-8 JSON manifest last. Include the three shared fields, `schema_version` (string `1.0.0`), `mode` (`initial` or `incremental`) and a nonempty `files` array. Each entry contains `entity`, `path` relative to the root, `record_count` (integer ≥ 0 after anomaly injection) and `sha256` (64 lowercase hex digits over the final file bytes).
4. Discover only completed manifests under control. Require a supported version, distinct paths confined to the matching published batch and entity, matching metadata, contiguous sequences, counts and checksums. Ignore unlisted parts. Withhold the whole batch on incomplete or conflicting evidence. Row-level quality issues are evaluated separately.
5. Treat published files and manifests as immutable. A replay of an identical manifest has the same delivery identity. A conflicting reuse of a batch ID is an error. Retry an incomplete transfer only after verifying existing parts match exactly. Future ingestion must track processing status independently.

### Local manifest lifecycle

After serialization, `prepare_batch` reads the exact inventory from the serializer result. It validates the CSVs and stores a staging manifest using the intended published paths. Never infer inventory from a partial directory. Preparation establishes the checksum baseline. Protect staging from external edits before and after preparation.

Both JSON files use identical UTF-8 bytes, two-space indentation, sorted object keys, entries sorted by published path and a final LF. The local reader rejects unknown fields, duplicate keys, unknown versions and missing entities. It requires canonical paths and rejects symlinks below the supplied roots.

`publish_batch` reads the staging manifest after a restart. An incomplete delivery can resume only if the staged inventory validates and all existing parts match. An existing completion manifest must verify before the publisher reports success. Readers call `lakehouse_lab.delivery.verify_batch` with the exact control file and root and use only the returned inventory. That check needs no staging directory or source generator.

Keep the test-only corruption manifest outside all three paths. The completion manifest contains no answer key.

## Version policy

Version the contract independently of the package. Patch revisions clarify wording, minor versions add compatible optional manifest metadata, and major versions change headers, required fields, types, units, null encoding or grain. Consumers must explicitly support the declared version before processing. Preserve historical contracts for replay.

## Producer state boundary

Source state versions, request IDs, reserved counters, clean snapshots and configuration fingerprints stay private to the producer. The public delivery identity remains the batch UUID. A pending reservation does not signal a complete delivery. Contract v1.0.0 remains unchanged.
