# ADR 0007 — Portable generation and managed storage

**Status — Accepted for the single-writer Databricks Free Edition lab.** Use Files API v2 for immutable publication to a managed volume and one managed Delta table for source state. The two adapters require implementation and integrated recovery validation before job deployment. Local execution follows [ADR 0003](0003-immutable-batch-publication.md), [ADR 0004](0004-persistent-source-state.md) and [ADR 0005](0005-generation-coordination-and-recovery.md).

## Context

[Experiment 0001](../experiments/0001-databricks-filesystem-compatibility.md) found that the serverless driver passed every initial probe. The managed volume denied hard-link creation. This affects both the [publisher](../../src/lakehouse_lab/generation/publication.py), which installs staged inventories, final CSVs and control manifests, and the [state store](../../src/lakehouse_lab/generation/state_store.py), which installs the initial reference snapshot and state document. Replacing those paths with volume paths would break initialization even though later JSON replacements passed.

[Experiment 0002](../experiments/0002-managed-publication.md) verified a completed delivery in a separate serverless execution. Closing an incomplete CSV or manifest left a prefix that blocked an exclusive retry. The reader even accepted one incomplete marker because only the trailing newline was absent. A saved reservation lets the driver regenerate exact bytes, but it cannot free an occupied final name.

## Decision

Keep one Python generator and one [coordinator](../../src/lakehouse_lab/generation/coordinator.py). The local entry point already injects the repository and publisher through the [storage protocols](../../src/lakehouse_lab/generation/storage.py).

| Responsibility | Local implementation | Selected Databricks implementation |
| --- | --- | --- |
| Source state repository | Private JSON snapshot and state | One managed Delta table |
| Batch publisher | Hard-link installation | Workspace Files API v2 with `overwrite=false`, exact readback and the control manifest written last |
| Temporary staging | Caller-supplied staging root | Fresh directory on the ephemeral driver |
| Verification | Independent manifest and CSV reader | Reuse the reader and compare exact manifest bytes with the recorded digest |

The repository initializes a source, loads its state and references, reserves identifiers and advances verified work. The publisher installs a prepared batch and supports verification by batch UUID, including the original manifest digest. Keep the existing CLI and Python API working without Spark. Supply the Spark session, storage paths and workspace configuration through a thin execution layer. Share validation, generation, anomaly injection and serialization across environments.

The workspace Files API v2 upload remains in Public Preview. Use verified TLS and scoped runtime OAuth for the selected endpoint. Bound requests and validate the configured volume root and each relative delivery path. Confirm the no-cost Free Edition entitlement for the planned workspace and use before managed validation. Public or cross-region network charges require a fresh cost review. [Files API v2 upload](https://docs.databricks.com/api/files/v2/upload-file) · [Free Edition terms](https://www.databricks.com/legal/databricks-free-edition) · [Networking costs](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management)

### Publication and recovery

Preserve [CSV contract 1.0.0](../contracts/csv-source-contract.md) and one writer per source. Hold the delivery root stable. Persist the request UUID, normalized configuration, resolved metadata and clean ranges before staging. A lost driver can regenerate the batch from that reservation and the clean references.

1. Prepare the CSVs and inventory on the driver. Install each complete part under its final relative path with a create-only PUT. Compare stored length and SHA-256 with the prepared inventory. On a conflict or uncertain response, read the exact target before deciding whether it can be reused. Reuse exact matches and stop on partial, different, or unclassified evidence.
2. Verify the published parts before installing `control/<batch_id>.json` last. Consumers discover only these manifests and verify the entire batch. Ingestion owns its processing history.
3. Verify the published delivery against the prepared inventory and canonical manifest bytes. Commit the source transition only after verification.
4. On a retry, reconcile any existing files and manifest against the pending request. If publication succeeded before the state commit, finish the transition once. If the commit outcome is unknown, reload state. For completed requests, check the original manifest digest and delivery, then return the original revision. Stop on missing or conflicting committed evidence.

Volume writes and Delta commits are separate operations. A verified manifest can be visible while the reservation is still pending. Recovery must reconcile the complete immutable delivery, advance the same reservation once, and verify the original manifest digest on later replays.

### State model

Start with one logical row per source in `metadata.generator_source_state`. Store the source identity, format version, reference JSON and digest, clean counters, last batch UUID, pending reservation, completed-request history, state digest and update timestamp. Keep two counters with distinct meanings.

| Operation | Transition version | Completed revision | Pending request |
| --- | ---: | ---: | --- |
| Initialize | 0 | 0 | None |
| Reserve A | 1 | 0 | A |
| Complete A | 2 | 1 | None |
| Replay A | 2 | 1 | None |

Guard updates by source, expected transition version and pending identity or absence. Verify the outcome and reload on stale or ambiguous writes. Serialize initialization and reject duplicate source rows. A completion updates counters, history, last batch, revision and pending status in one statement. Databricks documents single-table SQL statements as atomic transactions. The completed-request history grows over time, so measure its read and rewrite costs before expanding the workload. [Delta transaction guarantees](https://docs.databricks.com/aws/en/lakehouse/acid)

## Alternatives considered

| Candidate | Outcome |
| --- | --- |
| Python exclusive creation at final names | Rejected for this design. Duplicate rejection and reuse of identical files passed. All three shortened files blocked a retry. |
| Files API single-request upload | Select workspace v2 with explicit `overwrite=false`. The managed runs showed conflicting writes preserved the existing file and interrupted transfers recovered at the original paths. The regional v3 upload received HTTP 403. |
| Temporary file and move | [Databricks documents a copy followed by deletion](https://docs.databricks.com/aws/en/dev-tools/databricks-utils#mv). This cannot establish atomic installation. |
| Immutable attempt directories and a Delta readiness registry | A failed attempt could be abandoned under a unique name. Consumers would need table access and a committed pointer to the verified attempt. This changes CSV paths and discovery, requires orphan handling and needs a separate contract decision. |
| Mutable JSON on a volume | Small and portable, but initialization requires a different primitive and replacement durability is unresolved. |
| Immutable JSON snapshots | Avoid mutable replacement, but require safe creation, ordered transitions and selection of the latest complete state. Reconsider if Delta is infeasible. |
| One managed Delta table | Selected. Guarded single-table transitions preserved the reservation across separate serverless runs. Initialization uses the single-writer constraint. |

## Evidence and limits

[Experiment 0004](../experiments/0004-files-api-publication.md) simulated conditional single-request uploads at the existing manifest paths. All three interruptions recovered when the receiver discarded partial requests. Both policies that retained prefixes blocked retries. The [API reference](https://docs.databricks.com/api/files/v3/upload-file) documents create-only requests. The [volume guide](https://docs.databricks.com/aws/en/volumes/files-api/) requires a regional hostname and warns about transfer charges.

The [read-only assessment](../runbooks/files-api-access.md) confirmed v3 directory metadata access from both the local OAuth session and a serverless task using runtime OAuth. The [managed upload check](../milestones/01-synthetic-data-generation.md#phase-b--conditional-creation-denied) received HTTP 403 on the first PUT in both attempts of one submission. The endpoint's behavior on a duplicate or interrupted upload remains unknown.

The [guarded v3 submission](../milestones/01-synthetic-data-generation.md#phase-b2--guarded-v3-execution) had one attempt and confirmed the active volume owner. The first PUT still returned HTTP 403. The reason remains unknown.

The [guarded v2 run](../milestones/01-synthetic-data-generation.md#phase-b6--guarded-v2-execution) used the workspace endpoint with explicit `overwrite=false`. The original CSV survived both an identical duplicate and a conflicting create. One driver verified the original bytes after each completed request. No transfer was interrupted and no control manifest was written.

[Experiment 0005](../experiments/0005-files-api-v2-recovery.md) recovered three simulated interruptions when the receiver discarded partial bytes. In six other cases the independent reader rejected the incomplete delivery and the writer could not reclaim the occupied name. Both simulated lost acknowledgements reconciled without another PUT to the target.

The managed Files API v2 experiment passed five single-writer cases. Three interrupted uploads left absent targets at the observed checkpoints. Two withheld acknowledgements reconciled by verifying the exact stored files. Independent runs accepted all five batches after recovery at the original paths. The first injection stopped on an unclassified 404 and remains inconclusive. [Managed results](../experiments/0006-managed-files-api-v2-recovery.md#managed-results)

The Delta state experiment completed a previously reserved increment in a separate serverless run and matched a locally reconstructed final state digest. The state test used temporary driver deliveries. The publication test used durable volume files without the state repository. Integration must exercise both in the same workflow. [Delta state results](../experiments/0003-delta-state.md)

The samples cover one writer and small synthetic fixtures. Visibility between checkpoints, behavior at larger payloads and the actual network route remain unverified. Revisit the publication design if the integrated test exposes a visible prefix, blocked recovery or a cost outside the Free Edition scope.

## Implementation and integration acceptance

- **Publisher.** Exercise the shared contract against duplicate and conflicting targets, missing parts, interrupted CSV and manifest uploads, and uncertain responses. Require exact readback, manifest-last publication and fail-closed verification of committed deliveries.
- **State repository.** Exercise serialized initialization, duplicate and corrupt state rows, stale versions, conflicting reservations and ambiguous commit responses. A retry of the same pending request must reuse its identifier ranges. A completed retry must return the original revision.
- **Cross-execution recovery.** In a bounded, separately approved Free Edition test, stop after the complete manifest is visible and before the source-state commit. Start a fresh execution with the same request identity and discarded staging. Verify the delivery, preserve the existing files without a PUT, commit exactly one state transition, and confirm a later replay returns the recorded revision. Verify that a conflicting published file blocks the transition.
- **Deployment gate.** Preserve the local regression suite and confirm the integrated workflow, the single-writer controls and the zero-additional-cost operating scope before deploying the manual generator job.
