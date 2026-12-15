# Planned data flow

The Python package generates clean records in memory. The diagram shows the planned publication and ingestion stages. The [agricultural model](agricultural-data-model.md), [CSV contract](../contracts/csv-source-contract.md) and [generation plan](../milestones/01-synthetic-data-generation.md) describe how the two future jobs will exchange data.

```mermaid
flowchart LR
    G[data_generator] --> S[Staging]
    S --> L[Published CSV]
    subgraph data_ingestion_pipeline
        B[Bronze] --> V[Silver] --> A[Gold]
        V --> Q[Quarantine]
        B --> M[Run metadata]
        V --> M
        A --> M
    end
    L --> C[Verify completion manifest]
    C --> B
```

A source observation will describe a trait measured on a plot on a date. For example, Bronze should retain the source text for a height measurement and its delivery identity. Silver should quarantine an unparseable height while flagging an unusual numeric height for review. Gold can then count accepted measurements by trial. Preserve original files for replay and keep deliberate anomaly labels outside ingestion.

Begin with manual batch runs and safe reruns. Keep staging and checkpoints outside the published path. Verify storage completion semantics before enabling discovery. Evaluate arrival triggers only after testing duplicate delivery and retries.

For dev, evaluate a lakehouse_lab_dev catalog with landing, bronze, silver, gold and metadata schemas. If catalog creation is restricted, evaluate prefixed schemas in a writable catalog. Resolve identifiers at runtime. No storage resources exist in this project yet.
