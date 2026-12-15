import re
from dataclasses import fields
from pathlib import Path

from lakehouse_lab.generation import to_source_records


def test_every_row_follows_documented_headers(dataset):
    contract = (
        Path(__file__).resolve().parents[3] / "docs/contracts/csv-source-contract.md"
    )
    headers = dict(
        re.findall(r"### (\w+)\n\n```csv\n(.*)", contract.read_text(encoding="utf-8"))
    )
    source = to_source_records(dataset)
    assert {f.name for f in fields(source)} - {"mode"} == headers.keys()
    for entity, header in headers.items():
        rows = getattr(source, entity)
        assert len(rows) == len(getattr(dataset, entity))
        for row in rows:
            assert list(row) == header.split(",")
            assert all(isinstance(v, str) for v in row.values())
            assert row["source_system"] == dataset.source_system
            assert row["batch_id"] == str(dataset.batch_id)
            assert row["generated_at"] == "2026-12-15T00:00:00Z"


def test_source_preserves_contract_spelling(dataset):
    rows = to_source_records(dataset)
    assert rows.plots[0]["replication"] == "1"
    assert rows.seasons[0]["start_date"] == "2024-09-01"
    assert all(
        re.fullmatch(r"\d+\.\d{2}", r["observed_value"]) for r in rows.observations
    )
    assert rows.observations[3]["observed_value"].endswith(".00")
