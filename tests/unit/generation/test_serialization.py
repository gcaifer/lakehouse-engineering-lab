import csv
import re
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import Path

import pytest

from lakehouse_lab.generation import (
    AnomalyConfig,
    GenerationConfig,
    generate_dataset,
    inject_anomalies,
    serialize_dataset,
    to_source_records,
)


def read_rows(part):
    with part.path.open(encoding="utf-8", newline="") as handle:
        return list(csv.reader(handle, strict=True))


@pytest.mark.parametrize(("limit", "files"), [(10000, 8), (1000, 14)])
def test_default_delivery(tmp_path, limit, files):
    source = to_source_records(generate_dataset(GenerationConfig()))
    result = serialize_dataset(source, tmp_path, rows_per_file=limit)
    assert result.record_count == 7623
    assert len(result.files) == files
    assert set(tmp_path.rglob("*.csv")) == {p.path for p in result.files}
    assert len({p.entity for p in result.files}) == 8
    assert all(0 < p.record_count <= limit for p in result.files)


def test_contract_round_trip_and_coordinates(tmp_path, dataset):
    settings = AnomalyConfig(
        enabled=True,
        missing_value=0.1,
        duplicate_record=0.2,
        invalid_identifier=0.1,
        invalid_date=0.1,
        invalid_category=0.2,
        invalid_data_type=0.1,
        broken_reference=0.1,
        invalid_trait_value=0.1,
        outlier=0.1,
    )
    injection = inject_anomalies(dataset, settings)
    source = injection.dataset
    result = serialize_dataset(source, tmp_path, rows_per_file=17)
    contract = (
        Path(__file__).resolve().parents[3] / "docs/contracts/csv-source-contract.md"
    )
    headers = dict(
        re.findall(r"### (\w+)\n\n```csv\n(.*)", contract.read_text(encoding="utf-8"))
    )
    sequences = Counter()
    indices = defaultdict(list)
    positions = {}
    assert result.batch_directory == tmp_path / str(dataset.batch_id)
    for part in result.files:
        entity = part.entity
        sequences[entity] += 1
        filename = (
            f"{entity}_20261215T000000Z_{dataset.batch_id}_{sequences[entity]:04}.csv"
        )
        assert part.path == result.batch_directory / entity / filename
        raw = part.path.read_bytes()
        assert raw.endswith(b"\n") and b"\r" not in raw
        header, *rows = read_rows(part)
        assert header == headers[entity].split(",")
        assert len(rows) == part.record_count <= 17
        indices[entity].extend(part.source_indices)
        for number, (row, i) in enumerate(
            zip(rows, part.source_indices, strict=True), 1
        ):
            original = getattr(source, entity)[i]
            assert row == [
                r"\N" if original[k] is None else original[k] for k in header
            ]
            positions[entity, i] = (part.path, number)
    assert headers.keys() == indices.keys()
    for entity, order in indices.items():
        records = getattr(source, entity)
        key = headers[entity].split(",")[0]
        assert order == sorted(range(len(records)), key=lambda i: records[i][key])
    for event in injection.manifest:
        assert (event.entity_name, event.output_row_index) in positions


def test_escaping_nulls_and_column_order(dataset, tmp_path):
    source = to_source_records(dataset)
    names = ['  Estação, "Beta"  ', "A\nB", "C\rD", "E\r\nF", "", None]
    source = replace(
        source,
        locations=tuple(
            dict(
                reversed(list((source.locations[0] | {"location_name": name}).items()))
            )
            for name in names
        ),
    )
    parts = [
        p
        for p in serialize_dataset(source, tmp_path, 2).files
        if p.entity == "locations"
    ]
    assert [p.source_indices for p in parts] == [(0, 1), (2, 3), (4, 5)]
    assert [r[1] for p in parts for r in read_rows(p)[1:]] == names[:-1] + [r"\N"]
    assert '"  Estação, ""Beta""  "'.encode() in parts[0].path.read_bytes()


def test_replay_is_byte_identical_and_never_overwrites(dataset, tmp_path):
    source = to_source_records(dataset)
    first = serialize_dataset(source, str(tmp_path / "one"))
    second = serialize_dataset(source, tmp_path / "two")

    def contents(result):
        return {
            p.path.relative_to(result.batch_directory): p.path.read_bytes()
            for p in result.files
        }

    snapshot = contents(first)
    assert snapshot == contents(second)
    source.observations[0]["observed_value"] = "changed"
    with pytest.raises(FileExistsError):
        serialize_dataset(source, tmp_path / "one")
    assert contents(first) == snapshot


@pytest.mark.parametrize("limit", [False, 0, -1, 1.5, "10"])
def test_invalid_limit(dataset, tmp_path, limit):
    with pytest.raises(ValueError, match="rows_per_file"):
        serialize_dataset(to_source_records(dataset), tmp_path, limit)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("extra", "x"),
        ("observed_value", 123),
        ("observed_value", r"\N"),
        ("source_system", "changed"),
        ("generated_at", None),
        ("batch_id", "../other"),
    ],
)
def test_reject_structural_errors_before_writing(dataset, tmp_path, key, value):
    source = to_source_records(dataset)
    source.observations[-1][key] = value
    with pytest.raises(ValueError):
        serialize_dataset(source, tmp_path)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("batch_id", "../other"),
        ("generated_at", "2025-02-30T00:00:00Z"),
        ("generated_at", "2026-12-15T00:00:00+00:00"),
        ("generated_at", "2026-12-15T00:00:00"),
        ("generated_at", "2026-12-15T00:00:00-03:00"),
        ("source_system", " "),
    ],
)
def test_invalid_delivery_identity(dataset, tmp_path, key, value):
    source = to_source_records(dataset)
    for entity in (
        "crops",
        "seasons",
        "locations",
        "genotypes",
        "trials",
        "plots",
        "traits",
        "observations",
    ):
        for row in getattr(source, entity):
            row[key] = value
    with pytest.raises(ValueError):
        serialize_dataset(source, tmp_path)
    assert not list(tmp_path.iterdir())


def test_missing_column_empty_entity_and_sequence_overflow(dataset, tmp_path):
    source = to_source_records(dataset)
    with pytest.raises(ValueError, match="nonempty"):
        serialize_dataset(replace(source, plots=()), tmp_path)
    with pytest.raises(ValueError, match="9999"):
        serialize_dataset(replace(source, crops=source.crops * 5000), tmp_path, 1)
    del source.observations[-1]["observed_value"]
    with pytest.raises(ValueError, match="missing"):
        serialize_dataset(source, tmp_path)
    assert not list(tmp_path.iterdir())
