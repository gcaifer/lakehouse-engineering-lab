# Experiment 0002 — Exclusive publication under final names

## Question

Can a single writer use Python binary exclusive creation (`xb`) to publish complete, immutable CSVs and a completion manifest? [Experiment 0001](0001-databricks-filesystem-compatibility.md) established duplicate rejection on the managed volume but could not run the hard-link publisher there.

**Result — Reject direct exclusive writes to final names on both tested filesystems.** The managed volume hid all three partial files from a second handle while the writer was open. After close, each incomplete file occupied its final name and blocked an immutable retry. A separate execution verified the complete delivery.

## Method

The [diagnostic](../../src/lakehouse_lab/diagnostics/managed_publication.py) uses the same small eight-entity synthetic fixture as the filesystem baseline. It prepares the inventory in temporary staging and uses separate directories for a complete batch, a partial CSV, a partial manifest and a manifest missing its final line feed. The manifest cases have all eight verified CSVs. The CSV interruption has no completion signal.

For each interruption the writer flushes a prefix. A second handle in the same process attempts to read the final path before close and again after close. A retry attempts exclusive creation and may reuse only identical bytes. The notebook closes the shortened file normally. Only the local [subprocess tests](../../tests/integration/test_managed_publication.py) exit immediately after the flush, before normal close.

## Local observations

The initial report contained 11 passes and 7 failed safety checks. The independent read-only check passed in a fresh Python process.

| Probe | Observation |
| --- | --- |
| PUB-01–03 | Created a CSV, refused a duplicate and preserved the original on a conflicting retry. |
| PUB-06–07 | Reused an exact part, including after discarding the result of a successful write. |
| PUB-08, PUB-11 | Installed the manifest last, verified the complete batch and replayed the identical marker. |
| PUB-04, PUB-09, PUB-09B | Captured all three interrupted transfers. Passing these probes means the observation succeeded. |
| PUB-05, PUB-10, PUB-10B | All three visibility checks failed. Each prefix was readable before close. |
| PUB-09-V, PUB-09B-V | The reader rejected the half manifest but accepted the complete JSON object missing its final line feed. The latter failed the rejection check. |
| PUB-04-R, PUB-09-R, PUB-09B-R | All three recovery checks failed. Each retry preserved the prefix and stopped. |
| PUB-12 | Matched the independently retained report digest, the exact manifest digest and all referenced parts in the complete case. |

All three abrupt exits left the flushed prefix in place. A new writer refused to overwrite it. The independent reader checks the parsed inventory and referenced parts. It cannot infer a missing trailing newline without an expected byte representation. A producer holding the original digest can detect the difference.

## Databricks Free Edition observations

The exported notebook source and wheel matched the [reviewed artifact hashes](../milestones/01-synthetic-data-generation.md#step-1522b--offline-notebook-and-wheel-preparation) from revision `3c35041`. Two one-time submissions used serverless CPU environment 6 without retries. The probe reported Python 3.12.3 and package 0.1.0.

| Execution | Duration | Evidence |
| --- | ---: | --- |
| A · Probe | 36.554 s | Driver 11 pass, 7 fail. Managed volume 14 pass, 4 fail. All 18 probes ran on each target. |
| B · Read-only verification | 24.902 s | PUB-12 passed for the original complete volume delivery. |

Only PUB-05, PUB-10 and PUB-10B differed between the two targets. For each of those checks the driver exposed the prefix while the volume returned a missing path. After close, both targets exposed the same prefixes.

| Volume case | Reader after close | Exclusive retry | Failed checks |
| --- | --- | --- | --- |
| Half CSV | Prefix visible, no completion marker | Blocked | PUB-04-R |
| Half manifest | Invalid JSON rejected | Blocked | PUB-09-R |
| Manifest missing final LF | Valid JSON and all listed CSVs accepted | Blocked | PUB-09B-V, PUB-09B-R |

The last case left all agricultural records intact. The producer could detect the one-byte difference by comparing against the prepared bytes. The independent reader had no expected digest and accepted the inventory. A downstream consumer could therefore process a batch that the producer could not reconcile.

Both report digests were recomputed locally. Execution B used the retained volume UUID and digest and verified the report identity, exact manifest digest and every referenced CSV. It checked only the complete case. No interrupted file was repaired or retested in execution B. The process identity and physical host were not compared. Raw reports, run identifiers and workspace paths remain private.

## Decision boundary

Exclusive creation prevented replacement, but a short write followed by close left no path to finish under the same name. Hiding bytes until close did not solve this problem. Requiring canonical JSON would detect the missing LF while leaving every blocked retry unresolved. Clearing partial destinations would violate the current immutability rule.

Keep [ADR 0007](../decisions/0007-portable-generation-storage.md) proposed. Evaluate another publication mechanism before implementing a managed publisher. These observations establish neither cross-client visibility nor crash durability on managed storage. The [runbook](../runbooks/managed-publication.md) describes both modes. The production generator and CSV contract remain unchanged.
