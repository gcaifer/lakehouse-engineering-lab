# Experiment 0001 — Filesystem compatibility

## Question

Can the generator reuse its local staging, publication and state transitions on a serverless driver and a Unity Catalog managed volume? The experiments compare observed calls with the requirements of [ADR 0003](../decisions/0003-immutable-batch-publication.md), [ADR 0004](../decisions/0004-persistent-source-state.md) and [ADR 0005](../decisions/0005-generation-coordination-and-recovery.md).

**Result — Driver staging is viable. The existing publisher cannot run unchanged on the tested volume.** A hard-link attempt returned `PermissionError` with errno 1. The serverless driver passed the same operation. See the [runbook](../runbooks/filesystem-compatibility.md) for reproduction steps and [proposed ADR 0007](../decisions/0007-portable-generation-storage.md) for the design implications.

## Evidence

An isolated Ubuntu Python 3.12.16 environment installed the 0.1.0 wheel offline without pytest or runtime dependencies. One process wrote the experiment. A second process verified the same directory using the UUID and report digest returned by the first. All 40 initial probes and five persistence checks passed. One local run left 20 file names totaling 11,542 logical bytes. The largest file was 5,985 bytes. Timing fields can change the report size. Local temporary data was discarded after verification.

### Databricks Free Edition

The [diagnostic notebook](../../notebooks/diagnostics/01_filesystem_compatibility.py) and wheel from revision `4af8c1f` matched the uploaded artifacts byte for byte. Both manual runs used serverless CPU environment 6 without retries. The initial run reported Python 3.12.3 and package 0.1.0.

| Execution | Duration | Observations |
| --- | ---: | --- |
| A — Probe | 27.4 s | Driver 40 passed. Managed volume 29 passed, 1 denied and 10 skipped. |
| B — Read-only verification | 24.4 s | Managed volume 4 passed and 1 skipped. |

The first run retained the volume experiment identity and SHA-256 digest outside the volume. The second run matched them against the stored report, read the original fixture and confirmed synthetic state revision 3. We rechecked both initial report digests locally and matched the verification record to the original volume experiment. The runs were separate executions. Physical host reuse was not measured. Identifiers, raw reports and private storage paths stay outside Git.

### Probe matrix

| Probe IDs | Observation | Ubuntu | Serverless driver | Managed volume |
| --- | --- | --- | --- | --- |
| RT-01–04 | Python 3.12, standard library, package import and version | 4 pass | 4 pass | 4 pass |
| RT-05–06 | Temporary storage and OS API availability | 2 pass | 2 pass | 2 pass |
| FS-01–02 | Directory creation and nested parents | 2 pass | 2 pass | 2 pass |
| FS-03–06 | Text, binary, Unicode and CSV round trips | 4 pass | 4 pass | 4 pass |
| FS-07–10 | Listing, length, SHA-256 and reopening | 4 pass | 4 pass | 4 pass |
| EX-01–05 | Exclusive creation, duplicate rejection, preserved bytes, existing directory and digest | 5 pass | 5 pass | 5 pass |
| HL-01–05 | Link creation, byte comparison, removal of temporary name, destination collision and cross-directory link | 5 pass | 5 pass | 1 denied, 4 skipped |
| ST-01–03 | Synthetic state creation, flush and file synchronization | 3 pass | 3 pass | 3 pass |
| ST-04–05 | Replacement and revision check | 2 pass | 2 pass | 2 pass |
| ST-06–08 | Directory descriptor, directory synchronization and second replacement | 3 pass | 3 pass | 3 pass |
| PB-01–02 | Install one real part, then observe an incomplete delivery without a marker | 2 pass | 2 pass | 2 skipped |
| PB-03–04 | Resume with one reused part and reject a separate conflicting destination | 2 pass | 2 pass | 2 skipped |
| PB-05–06 | Compare the control manifest and all parts, then run the independent verifier | 2 pass | 2 pass | 2 skipped |
| PS-01–03 | Reopen the directory, read the fixture and verify the report against an independently retained digest | 3 pass | Ephemeral | 3 pass |
| PS-04–05 | Check state bytes and verify the completed diagnostic publication | 2 pass | Ephemeral | 1 pass, 1 skipped |

## What the checks establish

On the volume, HL-01 was denied. HL-02 through HL-05 and PB-01 through PB-06 were skipped because they depend on successful hard links. PS-05 then skipped verification of a publication that PB-06 could not establish. The denial applies to the tested environment. Its underlying cause remains unknown.

On Ubuntu and the serverless driver, the publisher stages a one-trial synthetic delivery locally. The first installation calls the same internal primitive used by the application. The experiment stops at this boundary and checks that no completion marker exists. The application then resumes publication. A local fault-injection test interrupts the control installation after all eight CSVs exist and checks that no completion signal was installed. PB-05 checks the final contents. An independent reader racing the writer is outside this experiment.

The state probes exercise individual primitives on synthetic JSON. They never call the live source store. The repeated replacement test expects revision 3. If the second replacement did not pass, the independent reader checks for the earlier verified revision 2 when available. A missing prerequisite makes the dependent result inconclusive for architecture selection.

The tests simulate unsupported links, unavailable exclusive mode, failed synchronization and replacement, denied access, ambiguous OS responses, exhausted time budgets, redirected paths and modified evidence. Simulated errors are separate from the Ubuntu baseline.

## Decision criteria

- Require successful sequential writes, reopening, listing and digest checks before considering managed file publication.
- A failed link, collision or cross-directory check prevents reuse of the current hard-link publisher on that storage. Test a separately approved implementation before changing the protocol.
- If replacement or synchronization lacks adequate guarantees, assess another persistent state design. Do not enable the existing state store on the volume based on a round trip alone.
- Investigate any loss of evidence between runs before proceeding. A successful digest comparison assumes the separately retained digest is trustworthy.
- Observing a successful system call cannot establish crash durability, atomic visibility to competing readers or support across future environments. Keep these properties open until documented guarantees and focused failure experiments support them.

Databricks documents [volume file limitations](https://docs.databricks.com/aws/en/volumes/volume-files) and [ephemeral driver storage](https://docs.databricks.com/aws/en/files/). The project still assumes one writer and trusted roots. Managed publication and transactional source state still require separate feasibility tests.
