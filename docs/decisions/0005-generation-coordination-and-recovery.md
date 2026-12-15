# ADR 0005 — Generation coordination and recovery

Accepted for local use in Step 1.4.3.3. Extends [ADR 0004](0004-persistent-source-state.md) and [ADR 0003](0003-immutable-batch-publication.md).

## Context

Publication makes a batch visible to consumers before the producer can commit its counters. An interruption in this interval can leave a complete delivery and a pending reservation. Remembering only the last completed batch also leaves older requests vulnerable to accidental replay.

## Decision

Use one writer, a trusted source state root and a stable delivery root. Initialize a source explicitly once. The caller persists a request UUID before execution and reuses it with identical inputs on every retry. Request identity is scoped to the source. A new UUID expresses a new request.

Use `execute_generation` for the whole operation. Check the completed history first, even when the next permitted mode has changed. Reject a changed configuration for the same UUID. For a matching completion, check the recorded digest of the exact manifest bytes, independently verify every listed part and return the original revision. Any failure stops the replay without repairing or replacing the published delivery.

For new work, reject conflicting reservations, reused batch IDs and infeasible anomaly or file counts. Persist the request, resolved metadata and clean allocation before generation. Retry a pending request in a fresh `<request_id>/<attempt_id>/<batch_id>` staging directory. Regeneration costs CPU and disk but avoids trusting incomplete staging. Keep earlier attempts for investigation.

Publish through the existing immutable publisher. Independently verify the result against the prepared inventory and canonical manifest bytes. Commit the following changes together by replacing `state.json` once.

- Append the completion keyed by request UUID with its batch UUID, generation timestamp, mode, revision, clean ranges, configuration and manifest digests, file count and exported row count.
- Advance the next identifiers to the exclusive end of the reserved clean ranges and increment the revision.
- Update the last batch UUID and clear the pending reservation.

Validate unique identities, contiguous revisions and identifier ranges, terminal counters and the state checksum on load. Keep anomaly truth and private history out of the public delivery.

## Recovery

| Interruption | Behavior on the same request |
| --- | --- |
| Before a reservation becomes visible | Reserve normally |
| After reservation or during staging | Regenerate with the saved metadata and clean ranges |
| During publication | Reuse identical files and refuse conflicting parts |
| After the completion manifest appears | Verify the delivery against the regenerated inventory and finish the state transition |
| During state replacement or after a lost response | Reload the state and follow either the pending or completed path |

If a completed manifest or part is missing or damaged, preserve the evidence and investigate the trusted source and delivery backups. Never reset counters, change request IDs or switch output roots to bypass an error.

## Alternatives and limits

Embedding history in the same JSON document makes counters and completion visible together. Separate per-request files would add another recovery boundary. Reading and rewriting the full history grows more expensive with each request. Reconsider indexed transactional storage if the workload grows.

Private state and its reference snapshot use format 2.0.0. Version 1.0.0 lacks the historical request identities needed for safe deduplication. Reject it without writing. Preserve legacy directories and use the original software for outstanding work. Continuing a legacy source requires a separately designed migration. Generator marker 2 and CSV contract 1.0.0 remain unchanged.

The protocol covers application interruptions with one local writer and unchanged roots. Publication and state advancement remain separate operations. It provides no multi-writer coordination, automatic staging cleanup, rollback detection, power-loss guarantee or end-to-end exactly-once ingestion. Managed storage needs separate validation.
