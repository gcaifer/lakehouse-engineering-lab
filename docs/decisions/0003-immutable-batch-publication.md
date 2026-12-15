# ADR 0003 — Publish verified batches through a completion manifest

Accepted for local initial deliveries in Stage 1.4.2.

## Context

A consumer can see a CSV before the last part of a batch exists. After a process restart, scanning a directory cannot tell the producer how many files it intended to send. The existing serializer knows the complete inventory in memory.

## Decision

Persist the verified inventory as `staging/<batch_id>/manifest.json`. Use identical content for `control/<batch_id>.json` after all final parts pass validation. A consumer discovers only completion manifests and verifies their listed files before ingestion. Shared delivery code has no dependency on generation.

For each local part, copy to a private temporary file beside its destination, close it and compare its SHA-256 to the inventory. Install the completed copy using [os.link](https://docs.python.org/3.12/library/os.html#os.link). The [Linux link operation](https://man7.org/linux/man-pages/man2/link.2.html) refuses existing destination names. Remove the temporary name after installation. Build the completion signal's temporary file at the output root to keep temporary names out of control.

## Alternatives and rationale

Direct writes can expose partial bytes. Overwriting renames can destroy previous deliveries. Linking directly from staging would let later edits mutate the published inode. A separate verified copy costs space and I/O but isolates the two lifecycles. A single completion marker covers any number of parts without a directory-wide atomic rename.

## Consequences and limits

- Assume one publisher, trusted roots and local filesystems supporting hard links. The root and control directory must share a filesystem. No overwrite fallback is attempted on unsupported storage.
- Existing matching parts can be reused. Readers use only listed parts. The producer rejects conflicting or unexpected CSVs in an incomplete batch. After completion, missing or modified parts require investigation.
- The guarantee is atomic appearance of each final name under the application's protocol. External writers can still change files. SHA-256 checks content against a trusted inventory and cannot authenticate a modified manifest.
- Crashes may leave hidden temporary names. There is no automatic garbage collection, multi-writer locking, power-loss durability or end-to-end exactly-once guarantee.
- Reassess installation and trigger semantics on managed volumes before deployment. The protocol can be reused independently of the local hard-link implementation.
