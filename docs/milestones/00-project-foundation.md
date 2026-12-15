# Milestone 0 — Project foundation

## Local results on 2026-12-14

Initialized main and installed uv 0.13.15 with managed Python 3.12.16. System Python remained 3.14.4. The lockfile fixes development dependencies, including Ruff 0.17.7 and pytest 9.2.0. The [uv build backend](https://docs.astral.sh/uv/concepts/build-backend/) keeps packaging in the same toolchain. A conventional venv and pip would require separate interpreter and locking decisions.

Locked sync, lint, formatting and one package metadata test passed. A wheel built successfully. Importing outside the repository returned 0.1.0. The same test passed in a fresh non-editable installation. This last check exercises packaged files because an editable installation can import directly from src.

Parsed workflow YAML and ran its shell steps locally. The [uv integration](https://docs.astral.sh/uv/guides/integration/github/) and checkout actions still need a hosted run after approved publication. Git has no remote.

## Workspace assessment and next decisions

No Databricks CLI or standard profile was detected. No authentication or compute was attempted. [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) limits serverless usage and concurrent job tasks. Start with one bounded run. General [workspace CLI authentication](https://docs.databricks.com/aws/en/dev-tools/cli/authentication) documentation does not establish Free Edition eligibility for unattended deployment.

1. Confirm Free Edition privately and inspect available serverless Python versions before deploying Python 3.12 code.
2. Inspect Catalog Explorer for catalog, schema, managed volume and table privileges without creating resources.
3. Inspect Jobs & Pipelines for serverless tasks and trigger options. Leave schedules disabled.
4. Verify workspace authentication options before CLI setup. Record capability results only. Keep automatic CI independent of credentials if secure deployment is unavailable.

After approval, define the agricultural model and CSV contract before implementing the generator. Verify the publication protocol separately from local generation.
