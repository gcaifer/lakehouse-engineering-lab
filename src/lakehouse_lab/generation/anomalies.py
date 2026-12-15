"""Inject controlled defects into copies of a clean generated dataset."""

from dataclasses import dataclass, field, replace
from random import Random
from uuid import UUID

from .anomaly_config import HEIGHT_SCENARIOS, OBSERVATION_SCENARIOS, AnomalyConfig
from .models import GeneratedDataset
from .source_records import SourceDataset, to_source_records


@dataclass(frozen=True, slots=True)
class AnomalyEvent:
    batch_id: UUID
    entity_name: str
    source_record_id: str
    source_row_index: int
    anomaly_type: str
    column_name: str | None
    original_value: str | None
    injected_value: str | None
    expected_action: str
    output_row_index: int


@dataclass(frozen=True, slots=True)
class InjectionResult:
    dataset: SourceDataset
    manifest: tuple[AnomalyEvent, ...] = field(repr=False)


def _observation_plan(
    data: GeneratedDataset, config: AnomalyConfig
) -> dict[str, list[int]]:
    size = len(data.observations)
    counts = {name: config.count(name, size) for name in OBSERVATION_SCENARIOS}
    heights = [i for i, row in enumerate(data.observations) if row.trait_id == "TRT003"]
    required = sum(counts[name] for name in HEIGHT_SCENARIOS)
    if required > len(heights):
        raise ValueError(
            f"Requested {required} height anomalies for {len(heights)} rows"
        )

    rng = Random(f"{config.seed}:anomalies:observations")
    reserved = rng.sample(heights, required)
    used = set(reserved)
    available = [i for i in range(size) if i not in used]
    rng.shuffle(available)
    plan = {}
    for name in OBSERVATION_SCENARIOS:
        pool = reserved if name in HEIGHT_SCENARIOS else available
        plan[name] = [pool.pop() for _ in range(counts[name])]
    return plan


def _absent_plot_id(data: GeneratedDataset) -> str:
    existing = {plot.plot_id for plot in data.plots}
    number = len(existing) + 1
    while f"PLT{number:06}" in existing:
        number += 1
    return f"PLT{number:06}"


def inject_anomalies(
    dataset: GeneratedDataset, config: AnomalyConfig
) -> InjectionResult:
    """Return source rows and a separate, test-only manifest with zero-based indices."""
    if not config.enabled:
        return InjectionResult(to_source_records(dataset), ())

    plan = _observation_plan(dataset, config)
    location_count = config.count("invalid_category", len(dataset.locations))
    plan["invalid_category"] = Random(f"{config.seed}:anomalies:locations").sample(
        range(len(dataset.locations)), location_count
    )
    changes = {
        "invalid_trait_value": ("observed_value", "-25.00"),
        "outlier": ("observed_value", "500.00"),
        "missing_value": ("observed_value", None),
        "invalid_data_type": ("observed_value", "abc"),
        "invalid_date": ("observation_date", "2025-02-30"),
        "broken_reference": ("plot_id", _absent_plot_id(dataset)),
        "invalid_category": ("region", "UNKNOWN_REGION"),
    }

    source = to_source_records(dataset)
    observations = list(source.observations)
    events = []
    for name, indices in plan.items():
        is_location = name == "invalid_category"
        for index in indices:
            row = source.locations[index] if is_location else observations[index]
            record_id = (
                dataset.locations[index].location_id
                if is_location
                else dataset.observations[index].observation_id
            )
            output_index = index
            if name == "duplicate_record":
                column = original = injected = None
                output_index = len(observations)
                observations.append(row.copy())
                action = "deduplicate"
            else:
                if name == "invalid_identifier":
                    column, injected = "observation_id", f"INVALID-{index + 1:06}"
                else:
                    column, injected = changes[name]
                original = row[column]
                row[column] = injected
                action = "warning" if name == "outlier" else "quarantine"
            events.append(
                AnomalyEvent(
                    batch_id=dataset.batch_id,
                    entity_name="locations" if is_location else "observations",
                    source_record_id=record_id,
                    source_row_index=index,
                    anomaly_type=name,
                    column_name=column,
                    original_value=original,
                    injected_value=injected,
                    expected_action=action,
                    output_row_index=output_index,
                )
            )
    return InjectionResult(
        replace(source, observations=tuple(observations)), tuple(events)
    )
