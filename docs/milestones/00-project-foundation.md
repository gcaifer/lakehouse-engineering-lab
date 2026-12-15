# Milestone 0 — Project foundation

## Local results on 2026-12-14

Initialized main and installed uv 0.13.15 with managed Python 3.12.16. System Python remained 3.14.4. The lockfile fixes development dependencies, including Ruff 0.17.7 and pytest 9.2.0. The [uv build backend](https://docs.astral.sh/uv/concepts/build-backend/) keeps packaging in the same toolchain. A conventional venv and pip would require separate interpreter and locking decisions.

Locked sync, lint, formatting and one package metadata test passed. A wheel built successfully. Importing outside the repository returned 0.1.0. The same test passed in a fresh non-editable installation. This last check exercises packaged files because an editable installation can import directly from src.

## Hosted CI

The public repository uses `origin/main`. The [first GitHub Actions run](https://github.com/gcaifer/lakehouse-engineering-lab/actions/runs/49441266289) passed on commit `e3f3cdd`, including locked dependency installation, linting, formatting and pytest. These checks require no Databricks credentials.

## Workspace assessment on 2026-12-14

The owner confirmed browser access to a personal Databricks Free Edition workspace. After browser authentication, Databricks CLI 1.31.0 returned an active identity. Read-only calls to list jobs, catalogs, schemas and volumes succeeded. No compute was started or resources created.

[Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) provides quota-limited serverless compute and allows up to five concurrent job tasks per account. Plan one bounded manual run at a time.

[Serverless environment versions](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/) 3 through 6 list Python 3.12.3, which satisfies the package requirement `>=3.12,<3.13`. Versions 1 and 2 fall outside that range. Workspace availability and actual package execution remain unverified.

### Workspace menus observed

The owner's screenshots show catalog creation, volume creation and upload to a volume. The schema creation dialog is also visible and allows the storage location to be left blank. Plan to use default managed storage. The workflow menu offers jobs, ETL pipelines and ingestion pipelines. The trigger editor lists scheduled, file arrival, table update, continuous, model update and upstream job completion options.

Keep manual batch runs as the starting point. In Milestone 6, evaluate file arrival against the published directory of a managed volume. Upstream job completion is a fallback that responds to the generator finishing and would miss independent deliveries. The screenshots establish menu visibility only. They do not establish that a trigger was saved, that a specific volume is eligible or that a job can run.

### Unity Catalog findings

- The signed-in principal has `CREATE_CATALOG` on the metastore. The proposed `lakehouse_lab_dev` catalog was absent from the visible catalog list. Prefer a dedicated dev catalog if [catalog creation](https://docs.databricks.com/aws/en/catalogs/create-catalog) with default storage succeeds after approval.
- One existing catalog and schema pair showed `USE_CATALOG`, `USE_SCHEMA`, `CREATE_TABLE` and `CREATE_VOLUME`. This provides a possible fallback using project-prefixed objects. These grants apply to that location only.
- The checks found an ownership match on an existing catalog but did not independently confirm an explicit `CREATE_SCHEMA` grant. No write operation was tested.

### Remaining checks before deployment

- Verify storage and schema creation in the selected catalog when resource creation is approved.
- [Managed volume creation](https://docs.databricks.com/aws/en/volumes/privileges) requires `USE CATALOG`, `USE SCHEMA` and `CREATE VOLUME`. File publication also needs read and write privileges on the volume. Visible menu items alone do not establish effective permissions.
- Inspect the serverless environment selector without starting compute. Close the trigger editor without saving changes.
- General [CLI authentication guidance](https://docs.databricks.com/aws/en/dev-tools/cli/authentication) does not establish Free Edition support for unattended deployment. Keep workspace identifiers and credentials outside this repository.

After approval, define the agricultural model and CSV contract before implementing the generator. Verify the publication protocol separately from local generation.
