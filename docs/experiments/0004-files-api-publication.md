# Experiment 0004 — Conditional uploads and interrupted requests

## Question

Can a writer use create-only uploads to recover a batch at its original paths? In this **offline simulation**, recovery depended on whether the receiver discarded a partial request. The conditional header alone could not prevent a shortened file from blocking a retry.

The [diagnostic](../../src/lakehouse_lab/diagnostics/files_api.py) constructs Python request objects with a fictional host. A local function handles the requests and returns simulated HTTP statuses. All files live in temporary directories. The experiment uses no sockets, workspace credentials, cloud storage or compute.

## Reproduce locally

From the repository root, use Python 3.12 and the locked environment.

```bash
uv sync --locked
uv run --locked pytest -q tests/unit/diagnostics/test_files_api.py tests/integration/test_files_api.py
uv run --locked python - <<'PYTHON'
from collections import Counter
from lakehouse_lab.diagnostics.files_api import run_files_api_experiment

for policy in ("discard", "retain", "expose"):
    report = run_files_api_experiment(incomplete=policy)
    print(policy, Counter(row["status"] for row in report["results"]))
    for case, observation in report["observations"].items():
        print(case, observation)
PYTHON
```

Each run stages eight synthetic CSVs and one control manifest. The default 60-second budget is checked between probes. A skipped or inconclusive check provides no evidence of safe publication.

## What the simulation tests

The [Files API v3 reference](https://docs.databricks.com/api/files/v3/upload-file) specifies a byte length for a single-request upload. The simulated receiver honors [`If-None-Match: *`](https://docs.databricks.com/aws/en/volumes/files-api/) and returns HTTP 412 for an occupied path. The writer checks the original SHA-256 before sending. After a success, duplicate response or lost acknowledgement, it requires the destination to match the intended bytes exactly.

| Checks | Evidence |
| --- | --- |
| FA-01–03 | Create one CSV, reject duplicate creation and preserve the original on a conflicting write. |
| FA-04 | Verify all eight published parts before installing the manifest. |
| FA-05–06 | Lose the acknowledgement after storing a CSV or manifest. Recover by reading the destination without issuing a second write to that path. |
| FA-07–09 | Interrupt a CSV halfway, a manifest halfway and a manifest one byte before completion. Observe the final path during and after interruption, then retry conditionally. |
| FA-10 | Deliberately bypass the writer's source check and submit a complete request containing a shortened manifest. Require the independent digest check to reject it. |
| FA-11 | Remove staging and verify the complete delivery using its batch ID, original manifest digest and stored files. |

## Results

| Simulated receiver | During interruption | After interruption | Successful retries | Checks passed |
| --- | --- | --- | ---: | ---: |
| `discard` | Absent | Absent | 3 of 3 | 11 of 11 |
| `retain` | Absent | Prefix | 0 of 3 | 8 of 11 |
| `expose` | Prefix | Prefix | 0 of 3 | 8 of 11 |

FA-07 through FA-09 failed deliberately for both receivers that retained prefixes. All six conflicting destinations kept their original bytes. The [restart tests](../../tests/integration/test_files_api.py) also regenerated a batch from new staging after interrupting its last CSV or its marker. Existing files kept their bytes and inode identities. The [request tests](../../tests/unit/diagnostics/test_files_api.py) cover missing headers, incorrect acknowledgements, timeouts and conflicting content.

### Why the last byte matters

The canonical manifest is 2,536 bytes. A disconnect after 2,535 bytes leaves an [incomplete HTTP/1.1 request](https://www.rfc-editor.org/rfc/rfc9112.html#section-6.3) when the sender declared 2,536. The model varies what the receiver does with that prefix. In a separate case the sender declares 2,535 bytes and sends exactly that many. The simulated receiver returns HTTP 200. Both JSON documents describe the same inventory, so the ordinary reader accepts the shortened document. The saved digest detects the missing newline. FA-10 passes only when that digest check fails as expected.

## Decision boundary

These are simulated receiver policies. No live request was sent to Databricks. The local observations use a second file handle within one process. They cannot establish server-side atomicity, cross-client visibility, network routing or cost.

Keep [ADR 0007](../decisions/0007-portable-generation-storage.md) proposed. Before a managed trial, confirm endpoint availability, supported authentication and a zero-additional-cost route for this Free Edition workspace. [Databricks networking guidance](https://docs.databricks.com/aws/en/security/network/serverless-network-security/cost-management) distinguishes same-region traffic from public-internet and cross-region egress. A future trial needs separate approval. It must demonstrate that interruption leaves either no destination or the complete expected bytes, including the final manifest newline.
