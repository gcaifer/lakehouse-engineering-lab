# ADR 0004 — Persistent source state and identifier reservations

Accepted for local use in Step 1.4.3.1.

## Context

Independent initial runs restart their identifiers. A continuing source needs to remember its next free identifiers across processes. Counting exported rows would allocate extra IDs for duplicates. Reconstructing references from CSV would also make injected defects permanent.

## Decision

Use one trusted local state root and a single writer per source. Keep two private JSON files under a validated source name. Neither file belongs in the consumer's CSV inventory.

- `reference_data.json` is an immutable snapshot of clean crops, seasons, locations, genotypes and traits. Build it with the same reference factory as the initial generator.
- `state.json` stores the source identity, state version, reference digest, revision, next free identifiers, last completed batch and at most one pending request. Revision zero permits only the initial reservation. Higher revisions permit incremental reservations.

A pending request binds the caller's UUID to the base revision, identifier ranges, resolved batch UUID and UTC timestamp, generator compatibility version and normalized inputs. The SHA-256 fingerprint covers the source, mode, generation inputs, anomalies, partition size and explicit metadata. Automatic metadata is assigned once outside the fingerprint. Equivalent decimal rates have the same spelling after normalization.

Keep the committed counters unchanged while work is pending. Replaying the same pending request returns the saved allocation. A different request or changed parameters must wait for reconciliation. Only a caller that has verified the delivery may call `advance` with the matching pending record. This step implements the state transition alone. The publication coordinator and completed request history are future work.

## Alternatives and rationale

JSON keeps a small state inspectable using the standard library. SQLite would simplify multi-record transactions but would introduce database and filesystem assumptions. Delta tables would require a processing runtime for local source operations. Sequential ranges preserve the existing public identifiers. Random identifiers would change the source contract.

## Recovery and limitations

Write a complete temporary file alongside the destination, flush and synchronize it, then install a new name exclusively or replace the mutable state atomically. Synchronize the containing directory on Ubuntu. After an interrupted replacement, reload before attempting another transition. A failure after replacement can leave the new state visible even when the caller saw an error.

The two-file initialization is not one transaction. An interrupted bootstrap can leave an incomplete directory. Refuse to initialize over it or infer new counters. Inspect the original source history and restore a known good snapshot before proceeding. A crash can leave temporary files. Never edit, delete or reset state to retry a batch.

Validate canonical JSON, version, source binding, checksums and reservation invariants when loading. Checksums detect accidental changes. They do not authenticate files or detect rollback of an entire valid snapshot. The caller controls the trusted root. Source names must match `[A-Za-z0-9][A-Za-z0-9_-]{0,127}`. Symlinks at the source directory and state files are refused.

Concurrent writers, automatic reconciliation, completed-request deduplication and managed-volume storage are outside this step. Reassess local filesystem guarantees before migrating.
