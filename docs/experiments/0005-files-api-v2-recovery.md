# Experiment 0005 — Files API v2 interruption and recovery

**Phase C proposal · Awaiting implementation approval.** The proposed experiment runs locally with Python 3.12, the locked project environment, synthetic records and temporary directories. It needs no network, Databricks credentials, compute or paid resources.

## Question

Can a single writer recover a delivery at its original paths after a connection fails, while an independent reader accepts only complete deliveries?

[Phase B.6](../milestones/01-synthetic-data-generation.md#phase-b6--guarded-v2-execution) showed that two completed requests could not replace an existing CSV in one managed run. It left three questions open. What can a reader see before the request ends? What remains after a disconnect? How should a restarted writer handle a missing acknowledgement?

## Recommended approach

Extend the [offline experiment](0004-files-api-publication.md) with a v2 request model. Keep its v3 cases and results reproducible. The [v2 reference](https://docs.databricks.com/api/files/v2/upload-file) specifies a successful 204 response and requires explicit `overwrite=false` to protect an existing path. It gives no guarantee about the visibility of incomplete transfers. Simulate several receiver behaviors so that the tests can detect unsafe outcomes.

| Alternative | Trade-off |
| --- | --- |
| Reuse the existing simulation with v2 requests | Exercises real batch bytes and recovery decisions deterministically. The receiver behavior remains an assumption. |
| Interrupt a managed upload first | Could leave a partial object at a final path before the reader and recovery checks are ready. Defer to a separate managed proposal. |
| Publish under new paths and record readiness in Delta | Avoids reusing an occupied path but changes discovery, retention and the delivery contract. Revisit under [ADR 0007](../decisions/0007-portable-generation-storage.md) if necessary. |

## Proposed implementation

1. **Prepare a repeatable delivery.** Use the existing eight-CSV fixture and [contract paths](../contracts/csv-source-contract.md#delivery-and-completion). Save the batch UUID, deterministic inputs and SHA-256 of the canonical manifest separately from staging. Give each case its own temporary delivery root. Verify every part before attempting the control manifest.
2. **Model the v2 requests.** Use a fictional host, explicit `?overwrite=false` on every PUT and a query-free GET. Keep the query out of the destination path. Check the full source digest and declared byte length before injecting a disconnect. Record declared and received lengths separately. Simulate 204 for creation and the observed 409 with an already-exists category for occupied paths. Stop on ambiguous errors.
3. **Observe visibility.** Pause the simulated receiver at a deterministic cutoff. Measure the target's visible length and digest during the pause, after disconnect and after recovery. At each checkpoint, ask a separate Python process to verify the batch using only the delivery root, batch ID and trusted manifest digest. Record raw file visibility separately from the reader's verdict. Bound each observation with a timeout.
4. **Restart the writer.** Discard the first staging directory and in-memory writer state. Regenerate from the same inputs and require the saved manifest digest. Reconcile existing paths before writing. Reuse byte-identical files, create only confirmed missing files and stop on a mismatch or unknown state. Never overwrite or delete conflicting evidence. An existing control manifest must verify with all its parts before any replay can succeed.
5. **Verify independently.** Remove regenerated staging. In a fresh process use [the existing verifier](../../src/lakehouse_lab/generation/local_storage.py) to check the exact control bytes against the trusted digest and validate the complete CSV inventory. Replay a successful delivery once and require zero additional PUTs.

## Fault matrix

Apply the first three cases to each receiver policy. Inject the cutoff after declaring the complete length, as described by [HTTP/1.1 message framing](https://www.rfc-editor.org/rfc/rfc9112.html#section-6.3).

| Case | Injection | Required evidence |
| --- | --- | --- |
| Last CSV | Disconnect halfway through its bytes | Earlier parts remain unchanged. No control file appears before all parts verify. |
| Control manifest | Disconnect halfway through the JSON | The reader withholds the batch. Recovery preserves all eight CSVs. |
| Final newline | Disconnect one byte before the canonical manifest ends | Even parseable JSON must fail the saved digest check. |
| Lost acknowledgement | Store the whole CSV or manifest, then lose the response | Reconcile the exact stored bytes without another PUT to that path. |
| Incorrect source | Supply a shortened manifest with a matching shorter declared length | Reject before sending. In a separate receiver-only control, show that an accepted short body still fails the trusted digest. |
| Conflicting or uncertain destination | Inject same-length corruption, an unclassified 409, a denied read or a timeout | Stop without replacement, deletion or a blind retry. Never report an accepted batch. |

| Simulated policy | During transfer | After disconnect | Expected recovery outcome |
| --- | --- | --- | --- |
| Discard incomplete bytes | Absent | Absent | Create the missing file once and verify the delivery. |
| Retain a prefix on close | Absent | Prefix | Reject the destination and preserve the prefix. |
| Expose a prefix immediately | Prefix | Prefix | Flag unsafe visibility and block recovery. |

## Acceptance criteria and test plan

- Report all nine interruption combinations plus both lost acknowledgements and the negative controls. Include observation stage, byte state, reader verdict, write counts and recovery outcome. Exclude payloads, private paths and identifiers.
- Require three successful recoveries under discard and six detected failures under retain and expose. Tests pass when they detect the expected unsafe behavior. Those six observations disqualify the corresponding storage behavior. A skipped, timed-out or inconclusive observation cannot establish safety.
- Compare pre-existing file bytes and local file identities before and after recovery. Require an exact manifest digest and all eight verified parts after every successful recovery. Keep the single-writer and manifest-last rules unchanged.
- Block real sockets in tests. Use the existing 60-second local probe budget, with bounded child processes and no timing sleeps. Run locked dependency sync, Ruff lint and format checks, focused diagnostic tests and the full pytest suite.

| Proposed files | Work |
| --- | --- |
| `src/lakehouse_lab/diagnostics/files_api.py` | Share fixture, receiver and observation helpers while preserving the v3 defaults and existing results. |
| `src/lakehouse_lab/diagnostics/files_api_v2_recovery.py` | Model v2 requests, reconciliation, restart and independent reader checks. |
| `tests/unit/diagnostics/test_files_api_v2_recovery.py` | Exercise request encoding, bounded failures, conflict classification and write counts. |
| `tests/integration/test_files_api_v2_recovery.py` | Run the matrix, process isolation, replay and reader checks against temporary files. |
| This experiment, README and milestone notes | Record reproduction steps, measured results and remaining uncertainties after implementation. |

## Decision boundary

Phase C would test how the client reacts to modeled failures. A local pass cannot establish Databricks atomicity or cross-driver visibility. Keep notebook 05, the production publisher, Delta state and the CSV contract unchanged.

Phase D would need a separate proposal for a bounded managed test with isolated synthetic paths, an independent reader and recovery in a later execution. Recheck [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and [networking costs](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management) before seeking separate upload and execution approvals. Leave ADR 0007 proposed until the managed evidence supports a decision.
