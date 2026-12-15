# Agricultural field trial model

Contract v1.0.0 describes synthetic source records before deliberate corruption. See the [CSV contract](../contracts/csv-source-contract.md) for delivery fields and the [generation plan](../milestones/01-synthetic-data-generation.md) for volumes.

To compare grain yield across sites, filter observations by the yield trait, join each plot to its trial and group by location. Joining on genotype alone would mix replications and trials. A plot represents one physical unit even when several plots contain the same genotype.

## Relationships

Each child references exactly one parent on each edge. A parent can exist before any children arrive.

```mermaid
erDiagram
    crops ||--o{ genotypes : crop_id
    crops ||--o{ trials : crop_id
    seasons ||--o{ trials : season_id
    locations ||--o{ trials : location_id
    trials ||--o{ plots : trial_id
    genotypes ||--o{ plots : genotype_id
    plots ||--o{ observations : plot_id
    traits ||--o{ observations : trait_id

    crops {
        string crop_id PK
        string crop_name
    }
    seasons {
        string season_id PK
        string season_name
        date start_date
        date end_date
    }
    locations {
        string location_id PK
        string location_name
        string region
    }
    genotypes {
        string genotype_id PK
        string crop_id FK
        string genotype_name
    }
    trials {
        string trial_id PK
        string crop_id FK
        string season_id FK
        string location_id FK
        date planting_date
        date harvest_date
    }
    plots {
        string plot_id PK
        string trial_id FK
        string genotype_id FK
        integer replication
        integer plot_number
    }
    traits {
        string trait_id PK
        string trait_name
        string measurement_unit
    }
    observations {
        string observation_id PK
        string plot_id FK
        string trait_id FK
        date observation_date
        decimal observed_value
    }
```

## Allocation for a continuing source

The state allocator assigns legitimate plots from `PLT000001` through `PLT899999`. It reserves `PLT900000` through `PLT999999` for deliberate broken references. An exclusive next cursor of 900000 means exhaustion. The allocator rejects a request crossing that boundary before recording it. The injector uses `PLT900000` for broken references so future batches cannot accidentally repair them. Trial, plot and observation IDs continue across deliveries. Plot numbers and replication numbers restart within each trial.

## Data dictionary

All listed fields and the three shared delivery fields are required and non-null in clean data. Each ID is a case-sensitive string with the indicated prefix and a nonzero sequence of ASCII digits padded on the left to at least three places. Use six places for plots and observations and four for trials and genotypes. Preserve leading zeros. Foreign keys use the parent's format and reference its primary key within the same source system.

The first column is the primary key (PK). Each FK names its parent column. Keys remain stable across batches. Scope every uniqueness check to the source system. Delivery metadata never participates in business keys.

### crops

One crop per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `crop_id` | string | PK | Stable identifier with prefix CRP |
| `crop_name` | string | — | Crop label, Soybean or Maize |

### seasons

One growing season per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `season_id` | string | PK | Stable identifier with prefix SEA |
| `season_name` | string | — | Season label such as 2025/2026 |
| `start_date` | date | — | First day, inclusive |
| `end_date` | date | — | Last day, inclusive |

### locations

One fictional experimental site per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `location_id` | string | PK | Stable identifier with prefix LOC |
| `location_name` | string | — | Unique synthetic site label |
| `region` | string | — | South, Midwest or Southeast |

### genotypes

One genetic material within a crop per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `genotype_id` | string | PK | Stable identifier with prefix GEN |
| `crop_id` | string | FK | Parent crop |
| `genotype_name` | string | — | Synthetic entry label unique within crop |

### trials

One field experiment per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `trial_id` | string | PK | Stable identifier with prefix TRL |
| `crop_id` | string | FK | Crop evaluated |
| `season_id` | string | FK | Growing season |
| `location_id` | string | FK | Host site |
| `planting_date` | date | — | First day of the trial |
| `harvest_date` | date | — | Final day of the trial |

### plots

One experimental unit per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `plot_id` | string | PK | Stable identifier with prefix PLT |
| `trial_id` | string | FK | Parent experiment |
| `genotype_id` | string | FK | Assigned material |
| `replication` | integer | — | Positive replicate index starting at 1 |
| `plot_number` | integer | — | Positive physical plot number within trial |

### traits

One measurable characteristic per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `trait_id` | string | PK | Stable identifier with prefix TRT |
| `trait_name` | string | — | Characteristic from the trait list below |
| `measurement_unit` | string | — | Canonical unit paired with the trait |

### observations

One measurement of one trait on one plot on one date per row.

| Column | Logical type | Key | Meaning |
| --- | --- | --- | --- |
| `observation_id` | string | PK | Stable identifier with prefix OBS |
| `plot_id` | string | FK | Measured unit |
| `trait_id` | string | FK | Characteristic measured |
| `observation_date` | date | — | Calendar day of measurement |
| `observed_value` | decimal(12,2) | — | Measurement in the trait’s canonical unit |

## Business keys and clean-data rules

- **BR001–BR004** Resolve every FK above. The genotype on a plot must belong to the crop of its trial, even if both IDs independently exist.
- Crop, season, location and trait names are unique within their respective reference tables. Genotypes use the pair (crop_id, genotype_name). Only trial_id distinguishes experiments that share a crop, season and location. Names serve as candidate keys in this synthetic domain only.
- **BR005–BR006** Both (trial_id, plot_number) and (trial_id, genotype_id, replication) must be unique. Each selected genotype occurs once in every replication. Number plots from 1 within each trial.
- **BR007–BR008** Require start_date ≤ planting_date < harvest_date ≤ end_date. Dates are local calendar dates without timezone conversion.
- **BR009–BR011** Resolve plot and trait. Require planting_date ≤ observation_date ≤ harvest_date. Enforce uniqueness of (plot_id, trait_id, observation_date) even when observation IDs differ. Multiple readings on the same day would require a new grain.
- **BR012** Apply the following synthetic constraints. They define the exercise and should not be used as agronomic thresholds. Flag unusual but admissible measurements for review. Preserve their values.

| Trait ID | Trait name | Unit | Clean value | Measurement date |
| --- | --- | --- | --- | --- |
| TRT001 | Grain yield | kg/ha | ≥ 0 | Harvest |
| TRT002 | Grain moisture | % | 0 through 100 | Harvest |
| TRT003 | Plant height | cm | > 0 | Between planting and harvest |
| TRT004 | Days to flowering | days | Whole days ≥ 0 | Planting plus the recorded days |

A height of 500.00 cm can be a review case under a synthetic warning rule. A height of -5.00 cm violates the contract. An observation with an unknown plot cannot be checked against trial dates until its parent resolves.
