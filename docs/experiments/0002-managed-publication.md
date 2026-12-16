# Experiment 0002 — Exclusive publication under final names

## Question

Can a single writer use Python binary exclusive creation (`xb`) to publish complete, immutable CSVs and a completion manifest? [Experiment 0001](0001-databricks-filesystem-compatibility.md) established duplicate rejection on the managed volume but could not run the hard-link publisher there.

**Local result — Reject direct exclusive writes as a replacement for the local publisher.** A second handle read incomplete files before close. A retry could neither replace them safely nor complete the delivery. Managed volume behavior remains untested in this experiment.

## Method

The [diagnostic](../../src/lakehouse_lab/diagnostics/managed_publication.py) uses the same small eight-entity synthetic fixture as the filesystem baseline. It prepares the inventory in temporary staging and uses separate directories for a complete batch, a partial CSV, a partial manifest and a manifest missing its final line feed. The manifest cases have all eight verified CSVs. The CSV interruption has no completion signal.

For each interruption the writer flushes a prefix. A second handle in the same process reads the final path before close and again after close. A retry attempts exclusive creation and may reuse only identical bytes. Separate [subprocess tests](../../tests/integration/test_managed_publication.py) exit immediately after the flush, before normal close. These cases measure application interruption on a local filesystem with one writer.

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

## Decision boundary

The tests pass when they reproduce these findings, including the failed safety checks. A valid complete case does not establish safe recovery. Keep [ADR 0007](../decisions/0007-portable-generation-storage.md) proposed. Require separate managed storage evidence for visibility, interruptions, create-only retries and independent verification. A test on one host cannot establish visibility to every reader or durability through power loss.

Follow the [local runbook](../runbooks/managed-publication.md). The production generator and CSV contract remain unchanged.
