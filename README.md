# Lakehouse Engineering Lab

How can we trace a trial summary back to individual plot measurements, even when a source sends duplicates or corrections? This personal learning project will explore that question with synthetic agricultural field trials, Apache Spark, Delta Lake and Databricks Free Edition.

**Milestone 0** provides an installable Python package, a packaging test and a CI workflow. The generator, ingestion pipeline and deployments are planned. No workspace credentials or Java installation are needed for the current checks.

**Sub-milestone 1.1** specifies the [agricultural model](docs/architecture/agricultural-data-model.md), [CSV contract](docs/contracts/csv-source-contract.md) and [generator configuration](docs/milestones/01-synthetic-data-generation.md). These documents describe planned behavior.

## Run the foundation on Ubuntu

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) (tested with 0.13.15). If the user installation directory is missing from your shell path, run `export PATH="$HOME/.local/bin:$PATH"`. From the repository root, run

```bash
uv python install
uv sync --locked
uv run --locked python -c 'import lakehouse_lab; print(lakehouse_lab.__version__)'
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pytest
```

The first setup needs internet access. The interpreter comes from `.python-version` and the isolated environment lives in `.venv/`. The version check should print `0.1.0`. Use `uv build --wheel` to package the library locally.

## Repository guide

- `src/lakehouse_lab/` exposes the installed package version. `tests/unit/` checks it against project metadata.
- `pyproject.toml` defines dependencies and quality rules. Keep `uv.lock` under version control.
- [CI](.github/workflows/ci.yml) checks pull requests into main and pushes to main. It has no deployment step.
- [Architecture](docs/architecture/overview.md) explains the planned data flow and [ADR 0001](docs/decisions/0001-modular-python-architecture.md) records the package boundary.
- [Foundation results](docs/milestones/00-project-foundation.md) distinguish local checks from pending platform validation.

## Roadmap and costs

1. Generate immutable CSV deliveries, preserve raw Bronze records, validate in Silver and summarize in Gold.
2. Handle incremental corrections and retries, then add orchestration, deployment controls and operational metrics.
3. Compare streaming and declarative pipelines, measure performance and evaluate local Spark portability.

Use only synthetic or public inputs. Keep local deliveries under ignored `data/`. Use [standard public GitHub runners](https://docs.github.com/en/billing/concepts/product-billing/github-actions) and bounded [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) runs within quotas. Avoid paid infrastructure, trials and continuous compute. Deployment is unavailable in this milestone.

## License

This project is available under the [MIT License](LICENSE).
