from collections import defaultdict
from dataclasses import replace
from uuid import uuid4

from lakehouse_lab.delivery import verify_batch
from lakehouse_lab.delivery.schema import COLUMNS, INCREMENTAL_ENTITIES
from lakehouse_lab.generation import (
    GenerationConfig,
    generate_dataset,
    generate_reserved_dataset,
    prepare_batch,
    publish_batch,
    serialize_dataset,
    to_source_records,
)
from lakehouse_lab.generation.state import NextIdentifiers, ReservationConfig
from lakehouse_lab.generation.state_store import StateStore


def test_three_verified_batches(tmp_path):
    config = GenerationConfig()
    store = StateStore(tmp_path / "private", config.source_system)
    store.initialize(config)
    _, snapshot = store.load()
    root = tmp_path / "consumer"
    manifests = []
    measurements = []
    seen = defaultdict(set)
    for index, count in enumerate((10, 2, 2)):
        mode = "incremental" if index else "initial"
        settings = ReservationConfig(
            replace(config, trials=count), mode=mode, rows_per_file=1000
        )
        pending = store.reserve(uuid4(), settings)
        data = generate_reserved_dataset(pending, snapshot)
        store = StateStore(tmp_path / "private", config.source_system)
        state, refs = store.load()
        assert refs == snapshot and state.pending_request == pending
        assert generate_reserved_dataset(state.pending_request, refs) == data
        if not index:
            assert data == generate_dataset(
                replace(
                    config, batch_id=pending.batch_id, generated_at=pending.generated_at
                )
            )
        source = to_source_records(data, mode=mode)
        entities = INCREMENTAL_ENTITIES if index else tuple(COLUMNS)
        for entity, columns in COLUMNS.items():
            rows = getattr(source, entity)
            assert bool(rows) == (entity in entities)
            keys = {row[columns[0]] for row in rows}
            assert len(keys) == len(rows) and keys.isdisjoint(seen[entity])
            seen[entity].update(keys)
        crops = {t.trial_id: t.crop_id for t in data.trials}
        genotypes = {g.genotype_id: g.crop_id for g in snapshot.genotypes}
        for trial in data.trials:
            assert trial.crop_id in seen["crops"]
            assert trial.location_id in seen["locations"]
            assert trial.season_id in seen["seasons"]
            plots = [p for p in data.plots if p.trial_id == trial.trial_id]
            assert [p.plot_number for p in plots] == list(range(1, 151))
            assert [p.replication for p in plots] == [1] * 50 + [2] * 50 + [3] * 50
        assert all(crops[p.trial_id] == genotypes[p.genotype_id] for p in data.plots)
        traits = defaultdict(set)
        for obs in data.observations:
            traits[obs.plot_id].add(obs.trait_id)
        assert traits == {p.plot_id: seen["traits"] for p in data.plots}
        measurements.append(tuple(o.observed_value for o in data.observations))
        staged = serialize_dataset(source, tmp_path / "staging", settings.rows_per_file)
        prepared = prepare_batch(staged)
        result = publish_batch(prepared.batch_directory, root)
        verified = verify_batch(result.manifest_path, root)
        assert verified == prepared.manifest and verified.mode == mode
        assert {entry.entity for entry in verified.files} == set(entities)
        assert len(verified.files) == (4 if index else 14)
        assert verified.record_count == (1502 if index else 7623)
        manifests.append(result.manifest_path)
        store.advance(pending, verified)

    assert measurements[1] != measurements[2]
    assert store.load()[0].next_identifiers == NextIdentifiers(15, 2101, 8401)
    for entity, prefix, width, count in (
        ("trials", "TRL", 4, 14),
        ("plots", "PLT", 6, 2100),
        ("observations", "OBS", 6, 8400),
    ):
        assert seen[entity] == {f"{prefix}{i:0{width}}" for i in range(1, count + 1)}
    (tmp_path / "private").rename(tmp_path / "offline")
    (tmp_path / "staging").rename(tmp_path / "archived")
    assert sum(verify_batch(path, root).record_count for path in manifests) == 10627
