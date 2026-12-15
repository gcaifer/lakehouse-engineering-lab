# Data flow

Local Python generation, staging, publication and verification are implemented. Databricks jobs and lakehouse ingestion remain planned. The [agricultural model](agricultural-data-model.md), [CSV contract](../contracts/csv-source-contract.md) and [generation plan](../milestones/01-synthetic-data-generation.md) describe how the two future jobs will exchange data.

```mermaid
flowchart LR
    G[Generator] --> S[Staging CSV]
    S --> P[Verified staging manifest]
    P --> L[Install and verify CSV parts]
    L --> D[Control manifest]
    D --> C[Independent verification]
    subgraph data_ingestion_pipeline
        B[Bronze] --> V[Silver] --> A[Gold]
        V --> Q[Quarantine]
        B --> M[Run metadata]
        V --> M
        A --> M
    end
    C -.-> B
```

A source observation will describe a trait measured on a plot on a date. For example, Bronze should retain the source text for a height measurement and its delivery identity. Silver should quarantine an unparseable height while flagging an unusual numeric height for review. Gold can then count accepted measurements by trial. Preserve original files for replay and keep deliberate anomaly labels outside ingestion.

See [the local publication decision](../decisions/0003-immutable-batch-publication.md). Begin ingestion with manual batch runs and safe reruns. Keep staging and checkpoints outside the published path. Verify storage completion semantics before enabling discovery. Evaluate arrival triggers only after testing duplicate delivery and retries.

For dev, evaluate a lakehouse_lab_dev catalog with landing, bronze, silver, gold and metadata schemas. If catalog creation is restricted, evaluate prefixed schemas in a writable catalog. Resolve identifiers at runtime. The dev catalog, metadata schema and internal managed volume exist. The [filesystem experiment](../experiments/0001-databricks-filesystem-compatibility.md) must inform the publication and persistence design before the generator uses managed storage.

## Private state for a continuing source

[Source state](../decisions/0004-persistent-source-state.md) lives in a separate, producer-only root such as `data/source_state/`. It stores clean references, at most one pending allocation and the completed request history. Ingestion must track its own processing progress independently.

The [local coordinator](../decisions/0005-generation-coordination-and-recovery.md) regenerates a pending request in an isolated staging attempt. It reuses matching published files, verifies the completed delivery and atomically commits the source counters and history. A retry after this commit checks the original published bytes and returns the recorded revision. The delivery root must remain stable across executions.

## Local command execution

The installed [CLI](../decisions/0006-cli-and-structured-logging.md) translates terminal inputs into the existing configuration types. Source initialization and read-only inspection use the state store. Generation delegates to the coordinator. Verification reads only the public manifest and its listed CSVs. The CLI owns result rendering, stderr events and process exit codes. The [local runbook](../runbooks/local-generation.md) describes operational recovery.
