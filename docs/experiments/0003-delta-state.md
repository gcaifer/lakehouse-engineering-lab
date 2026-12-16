# Experiment 0003 — Delta source state recovery

## Question and result

Can one writer leave a reservation in a managed Delta table and complete it in a separate serverless run without allocating new identifiers? **Yes, for the two synthetic requests tested.** The second run verified the original checkpoint and completed the reserved increment with a single conditional update. The final state digest matched a local reconstruction of both requests.

## Method

Two distinct one-time submissions used the same [reviewed artifacts](../milestones/01-synthetic-data-generation.md#step-1523c--local-delta-artifacts) in serverless environment 6 on Databricks Free Edition. Both finished on their first attempt. Each had a 600-second timeout and no automatic retries. The [runbook](../runbooks/delta-state.md) describes the inputs, checks and SQL limits.

The probe created one managed table in the development metadata schema. It wrote the initial state, reserved A, verified A's temporary delivery and completed A. A stale version-zero update left the completed row unchanged. The probe reserved B and stopped. Recovery received the original experiment UUID and state digest. It rebuilt the expected checkpoint, compared it with the stored state, verified B's temporary delivery and committed the completion. Two subsequent reads agreed.

| Observation | Probe | Recovery |
| --- | ---: | ---: |
| Run duration (s) | 63.832 | 26.034 |
| SQL calls | 14 | 4 |
| Client time in SQL calls (s) | 39.932 | 5.992 |
| Transition version | 3 | 4 |
| Completed revision | 1 | 2 |
| Pending request | B | None |
| State JSON bytes | 1,887 | 1,389 |
| Reference JSON bytes | 1,485 | 1,485 |

The recovery read the checkpoint in 1.492 seconds, updated it in 2.907 seconds and reread it in 0.827 and 0.766 seconds. Replacing the pending configuration with a completion entry reduced the size of this particular row. Completed history still grows with each request.

## Interpretation

- **State continuity.** The local reconstruction matched the probe and recovery digests. It preserved A's completion, used B's original identifier ranges and contained exactly two completions with 28 and 11 records. The next trial, plot and observation identifiers were `TRL0003`, `PLT000005` and `OBS000017`.
- **Failure checks.** The two runs covered all 15 diagnostic IDs. The probe rejected a second initialization before insertion. Recovery injected a corrupt document and duplicate rows in memory. No managed row was deliberately corrupted. All SQL calls returned. The [local tests](../../tests/integration/test_delta_experiment.py) simulated timeouts before and after a write and verified that repeating recovery required only reads.
- **Cost evidence.** The runs used the existing [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) workspace without paid resources. The CLI exposed no remaining compute balance. Client timings and JSON sizes cannot establish quota consumption, physical storage or costs at larger scales.
- **Scope.** Initialization assumes one writer. The experiment did not exercise concurrent initialization, a serverless crash or recovery of durable delivery files. Each synthetic batch was verified on temporary driver storage. Only the Delta state persisted across the two runs.

Keep Delta as a candidate for the single-writer state repository in [ADR 0007](../decisions/0007-portable-generation-storage.md). The [managed publication failures](0002-managed-publication.md) remain unresolved. The diagnostic table and workspace artifacts were retained for separately approved inspection or cleanup.
