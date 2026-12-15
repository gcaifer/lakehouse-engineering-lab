# ADR 0007 — Portable generation and managed storage

**Status — Proposed.** Step 1.5.1.3e.1 approves the direction for evaluation. Acceptance depends on the publication and Delta experiments below. [ADR 0003](0003-immutable-batch-publication.md), [ADR 0004](0004-persistent-source-state.md) and [ADR 0005](0005-generation-coordination-and-recovery.md) still govern local execution.

## Context

[Experiment 0001](../experiments/0001-databricks-filesystem-compatibility.md) found that the serverless driver passed every initial probe. The managed volume denied hard-link creation. This affects both the [publisher](../../src/lakehouse_lab/generation/publication.py), which installs staged inventories, final CSVs and control manifests, and the [state store](../../src/lakehouse_lab/generation/state_store.py), which installs the initial reference snapshot and state document. Replacing those paths with volume paths would break initialization even though later JSON replacements passed.

## Proposed decision

Keep one Python generator and one coordinator. Introduce two small interfaces where the [coordinator](../../src/lakehouse_lab/generation/coordinator.py) currently selects local infrastructure.

| Responsibility | Local implementation | Proposed Databricks implementation |
| --- | --- | --- |
| Source state repository | Private JSON snapshot and state | One managed Delta table |
| Batch publisher | Hard-link installation | Managed volume adapter with verified, create-only writes |
| Temporary staging | Caller-supplied staging root | Fresh directory on the ephemeral driver |
| Verification | Independent manifest and CSV reader | Reuse the reader and compare exact manifest bytes with the recorded digest |

The repository initializes a source, loads its state and references, reserves identifiers and advances verified work. The publisher installs a prepared batch and supports verification by batch UUID, including the original manifest digest. Keep the existing CLI and Python API working without Spark. Supply the Spark session, storage paths and workspace configuration through a thin execution layer. Share validation, generation, anomaly injection and serialization across environments.

### Publication and recovery

Preserve [CSV contract 1.0.0](../contracts/csv-source-contract.md) and one writer per source. Hold the delivery root stable. Persist the request UUID, normalized configuration, resolved metadata and clean ranges before staging. A lost driver can regenerate the batch from that reservation and the clean references.

1. Prepare the CSVs and inventory on the driver. Install each complete part under its final relative path without overwriting any existing file. Reuse only exact matches.
2. Verify the published parts before installing `control/<batch_id>.json` last. Consumers discover only these manifests and verify the entire batch. Ingestion owns its processing history.
3. Verify the published delivery against the prepared inventory and canonical manifest bytes. Commit the source transition only after verification.
4. On a retry, reconcile any existing files and manifest against the pending request. If publication succeeded before the state commit, finish the transition once. If the commit outcome is unknown, reload state. For completed requests, check the original manifest digest and delivery, then return the original revision. Stop on missing or conflicting committed evidence.

Volume writes and Delta commits are separate operations. A transaction on the state table cannot roll back a CSV upload. Recovery must cover the gap between these operations.

### Proposed state model

Start with one logical row per source in `metadata.generator_source_state`. Store the source identity, format version, reference JSON and digest, clean counters, last batch UUID, pending reservation, completed-request history, state digest and update timestamp. Keep two counters with distinct meanings.

| Operation | Transition version | Completed revision | Pending request |
| --- | ---: | ---: | --- |
| Initialize | 0 | 0 | None |
| Reserve A | 1 | 0 | A |
| Complete A | 2 | 1 | None |
| Replay A | 2 | 1 | None |

Guard updates by source, expected transition version and pending identity or absence. Verify the outcome and reload on stale or ambiguous writes. Serialize initialization and reject duplicate source rows. A completion must update counters, history, last batch, revision and pending status in one statement. [Delta transaction guarantees](https://docs.databricks.com/aws/en/lakehouse/acid) make this single-table design attractive. The growing history increases read and rewrite costs. Measure those costs before expanding the workload.

## Alternatives and evidence needed

| Candidate | Trade-off and next decision |
| --- | --- |
| Python exclusive creation | Sequential duplicate rejection passed. Test interrupted writes, incomplete final names, retries and reader visibility for both CSVs and control files. |
| Files API | [Version 2](https://docs.databricks.com/api/files/v2/upload-file) requires explicit `overwrite=false` for protection. [Version 3](https://docs.databricks.com/api/files/v3/upload-file) supports conditional single-request uploads. Check availability, authentication, failure semantics and [potential transfer charges](https://docs.databricks.com/aws/en/volumes/files-api/) before any use. |
| Temporary file and move | [Databricks documents a copy followed by deletion](https://docs.databricks.com/aws/en/dev-tools/databricks-utils#mv). This cannot establish atomic installation. |
| Delta readiness registry | Would change how consumers discover deliveries and require table access for file ingestion. Retain manifest discovery. |
| Mutable JSON on a volume | Small and portable, but initialization requires a different primitive and replacement durability is unresolved. |
| Immutable JSON snapshots | Avoid mutable replacement, but require safe creation, ordered transitions and selection of the latest complete state. Reconsider if Delta is infeasible. |

## Acceptance conditions

- **Publication experiment.** Start with exclusive writes in isolated storage. Test duplicate and conflicting destinations, interruption during parts and marker writes, reader visibility, retries after lost responses and verification in another execution. Withhold adoption if a partial file can be mistaken for a complete delivery or recovery requires silently replacing immutable content.
- **Delta experiment.** In a bounded Free Edition test, verify initialization, stale updates, duplicate detection, lost responses, cross-execution recovery and the cost of state operations. Require a zero-additional-cost path. Keep the single-writer constraint.
- **Review.** Record the results and select or revise both implementations before accepting this ADR. Preserve the local regression suite, test both interfaces with injected failures and verify the integrated workflow before deploying a generator job.
