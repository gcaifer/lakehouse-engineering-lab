# Lakehouse Engineering Lab working agreements

Build an independent public learning portfolio around agricultural field experiments. Use English for all interactions, code, identifiers, logs, documentation and Git activity. Teach the underlying concepts and trade-offs.

## Work in approved increments

- Inspect existing work first. Explain objectives, alternatives, recommendations, affected files and resources, acceptance criteria and tests. Verify availability and cost against current official documentation before adopting tools or platform features.
- Obtain explicit approval for each milestone before implementation. Ask about material architectural changes. Preserve unrelated edits and create only components with current uses.
- Require separate approval for commits, pushes, merges, publication, remote changes, deployments, job execution, triggers, schedules, licensing and platform migration.
- Report actual checks, failures and limitations. Update README and milestone notes, record consequential decisions in lightweight ADRs, propose atomic Conventional Commits and wait for approval before advancing.
- Use main and short-lived English branches. Link focused issues and PRs to milestones. Document test evidence in PRs and reserve version tags for verified releases.

## Cost and privacy

- Zero additional cost. Use personal Databricks Free Edition and GitHub Free with standard public Linux runners. No trials, credits, paid services, employer resources or upgrades. Respect quotas and prefer manual bounded runs.
- Use synthetic or public data only. Keep credentials, private workspace identifiers, personal details and local deliveries out of Git and logs. Never give untrusted PR code deployment credentials.

## Implementation and checks

- Use Python 3.12, uv and the locked environment. Follow PEP 8, Ruff, 88 columns, snake_case identifiers, typed public functions and UTC timestamps. Handle failures explicitly.
- Keep reusable Python and PySpark functions in src. Isolate session setup, dbutils, authentication, paths and job parameters in thin execution layers. Parameterize dev settings and favor portable Spark and Delta APIs.
- Keep generation independent from ingestion. Publish immutable complete files. Preserve provenance, separate warnings from quarantine and keep anomaly truth private to tests. Verify reruns and recovery before promising delivery guarantees.
- Run uv sync --locked, uv run --locked ruff check ., uv run --locked ruff format --check . and uv run --locked pytest. Use small deterministic tests. Add local Spark integration and end-to-end checks as applicable. Keep basic CI independent of Databricks.
